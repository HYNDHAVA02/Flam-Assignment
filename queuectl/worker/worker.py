"""Worker process for polling and executing jobs."""

import time
import signal
import sys
import os
import subprocess
import json
from typing import Optional, Tuple
from datetime import datetime

from queuectl.models.config import QueueConfig
from queuectl.models.job import Job, JobState
from queuectl.aws.sqs_client import SQSClient
from queuectl.aws.dynamodb_client import DynamoDBClient
from queuectl.aws.cloudwatch_client import CloudWatchLogsClient
from queuectl.aws.cloudwatch_metrics_client import CloudWatchMetricsClient
from queuectl.retry import should_retry, calculate_backoff_delay
from queuectl.logging_utils import StructuredLogger
from queuectl.credentials import CredentialManager, CredentialError


class Worker:
    """Worker that polls SQS queue and executes jobs."""
    
    def __init__(
        self,
        queue_url: str,
        table_name: str,
        log_group_name: str = '/queuectl/workers'
    ):
        """Initialize worker with AWS resource identifiers.
        
        Args:
            queue_url: SQS queue URL to poll
            table_name: DynamoDB table name for job store
            log_group_name: CloudWatch log group name for worker logs
        """
        self.queue_url = queue_url
        self.table_name = table_name
        self.log_group_name = log_group_name
        
        # Check credentials before initializing clients
        try:
            cred_info = CredentialManager.check_credentials()
            region = CredentialManager.check_region()
            print(f"Worker starting with credentials from: {cred_info.get('source', 'unknown')}")
            print(f"Region: {region}")
        except CredentialError as e:
            print(f"ERROR: {e}", file=sys.stderr)
            sys.exit(1)
        
        # Worker identification (must be set before anything that calls _log)
        self.worker_id = os.environ.get('HOSTNAME', 'local-worker')
        
        # Setup structured logging
        self.structured_logger = StructuredLogger(
            'queuectl.worker',
            context={'worker_id': self.worker_id, 'component': 'worker'}
        )
        
        # Initialize AWS clients
        self.sqs_client = SQSClient(queue_url)
        self.dynamodb_client = DynamoDBClient(table_name)
        self.cloudwatch_client = CloudWatchLogsClient(log_group_name)
        self.metrics_client = CloudWatchMetricsClient()
        
        # Load configuration from SSM
        self.config: Optional[QueueConfig] = None
        self._load_config()
        
        # Shutdown flag for graceful termination
        self.shutdown_requested = False
        
        # Current job being processed (for graceful shutdown)
        self.current_job: Optional[Job] = None
        self.current_receipt_handle: Optional[str] = None
        
        # Register signal handlers
        self._register_signal_handlers()
    
    def _load_config(self) -> None:
        """Load configuration from SSM Parameter Store."""
        self.config = QueueConfig.load_from_ssm()
        self._log(f"Configuration loaded: max_retries={self.config.max_retries}, "
                  f"backoff_base={self.config.backoff_base}, "
                  f"poll_interval={self.config.poll_interval}")
        
        # Also log with structured logger if available
        if hasattr(self, 'structured_logger'):
            self.structured_logger.info(
                "Configuration loaded from SSM",
                max_retries=self.config.max_retries,
                backoff_base=self.config.backoff_base,
                poll_interval=self.config.poll_interval,
                visibility_timeout=self.config.visibility_timeout,
                max_runtime=self.config.max_runtime
            )
    
    def _refresh_config_if_needed(self) -> None:
        """Refresh configuration from SSM if cache is stale (every 5 minutes)."""
        if self.config and self.config.should_refresh():
            self._log("Refreshing configuration from SSM...")
            self.structured_logger.info("Refreshing configuration from SSM")
            self.config = QueueConfig.load_from_ssm()
            self._log("Configuration refreshed")
            self.structured_logger.info(
                "Configuration refreshed",
                max_retries=self.config.max_retries,
                backoff_base=self.config.backoff_base
            )
    
    def _register_signal_handlers(self) -> None:
        """Register signal handlers for graceful shutdown.
        
        Registers handlers for SIGTERM and SIGINT to enable graceful shutdown.
        When a signal is received, the worker will complete the current job
        before exiting.
        """
        def signal_handler(signum, frame):
            """Handle shutdown signals."""
            signal_name = 'SIGTERM' if signum == signal.SIGTERM else 'SIGINT'
            self._log(f"Received {signal_name} signal, initiating graceful shutdown...")
            self.structured_logger.info(
                "Shutdown signal received",
                signal=signal_name,
                current_job_id=self.current_job.id if self.current_job else None
            )
            self.shutdown_requested = True
            
            # Log current job status
            if self.current_job:
                self._log(f"Will complete current job {self.current_job.id} before exiting")
            else:
                self._log("No job currently processing, will exit after current poll")
        
        # Register handlers for SIGTERM (sent by systemd/EC2) and SIGINT (Ctrl+C)
        signal.signal(signal.SIGTERM, signal_handler)
        signal.signal(signal.SIGINT, signal_handler)
        
        self._log("Signal handlers registered for graceful shutdown")
    
    def _log(self, message: str) -> None:
        """Log message to stdout and CloudWatch.
        
        Args:
            message: Log message
        """
        timestamp = datetime.utcnow().isoformat()
        log_line = f"[{timestamp}] [{self.worker_id}] {message}"
        print(log_line)
        
        # Also send to CloudWatch (best effort, don't fail if it errors)
        try:
            self.cloudwatch_client.put_log_event(
                log_stream_name=self.worker_id,
                message=log_line
            )
        except Exception as e:
            print(f"Warning: Failed to send log to CloudWatch: {e}")
    
    def run(self) -> None:
        """Main worker loop - poll for jobs and execute them.
        
        This is the main entry point for the worker process.
        It runs an infinite loop that:
        1. Polls SQS for messages
        2. Processes received jobs
        3. Handles empty responses gracefully
        4. Refreshes configuration periodically
        5. Respects shutdown signals
        """
        self._log(f"Worker starting with queue: {self.queue_url}")
        self.structured_logger.info(
            "Worker started",
            queue_url=self.queue_url,
            table_name=self.table_name,
            log_group=self.log_group_name
        )
        
        while not self.shutdown_requested:
            try:
                # Refresh configuration if needed (every 5 minutes)
                self._refresh_config_if_needed()
                
                # Poll SQS for messages with long polling
                self._log(f"Polling queue (wait_time={20}s)...")
                messages = self.sqs_client.receive_messages(
                    max_messages=1,
                    wait_time_seconds=20,
                    visibility_timeout=self.config.visibility_timeout
                )
                
                # Handle empty responses gracefully
                if not messages:
                    self._log("No messages received, continuing to poll...")
                    time.sleep(self.config.poll_interval)
                    continue
                
                # Process each message (typically just 1)
                for message in messages:
                    if self.shutdown_requested:
                        self._log("Shutdown requested, stopping message processing")
                        break
                    
                    self._process_message(message)
                
                # Brief pause before next poll
                time.sleep(self.config.poll_interval)
                
            except KeyboardInterrupt:
                self._log("Keyboard interrupt received, shutting down...")
                self.structured_logger.info("Keyboard interrupt received")
                self.shutdown_requested = True
            except Exception as e:
                self._log(f"Error in worker loop: {e}")
                self.structured_logger.error("Worker loop error", error=str(e))
                # Continue running despite errors
                time.sleep(self.config.poll_interval)
        
        # Graceful shutdown - handle any in-flight job
        self._perform_graceful_shutdown()
        
        self._log("Worker shutdown complete")
        self.structured_logger.info("Worker shutdown complete")
    
    def _perform_graceful_shutdown(self) -> None:
        """Perform graceful shutdown operations.
        
        Ensures that any in-flight job state is properly updated before exit.
        Logs shutdown event to CloudWatch.
        """
        self._log("Performing graceful shutdown...")
        
        # If there's a current job being processed, ensure its state is updated
        if self.current_job:
            self._log(f"Current job {self.current_job.id} was interrupted during shutdown")
            
            # If job is in processing state, we should return it to pending
            # so another worker can pick it up (the visibility timeout will expire)
            if self.current_job.state == JobState.PROCESSING:
                try:
                    success = self.dynamodb_client.update_job_state(
                        job_id=self.current_job.id,
                        state=JobState.PENDING,
                        attempts=self.current_job.attempts,
                        error="Worker shutdown during processing",
                        expected_state=JobState.PROCESSING
                    )
                    if success:
                        self._log(f"Job {self.current_job.id} state reset to PENDING")
                    else:
                        self._log(f"Job {self.current_job.id} state was already updated by another process")
                except Exception as e:
                    self._log(f"Warning: Failed to update job state during shutdown: {e}")
        
        # Log shutdown event to CloudWatch
        try:
            self.cloudwatch_client.put_log_event(
                log_stream_name=self.worker_id,
                message=f"Worker {self.worker_id} shutdown gracefully at {datetime.utcnow().isoformat()}"
            )
        except Exception as e:
            self._log(f"Warning: Failed to log shutdown event to CloudWatch: {e}")
    
    def _process_message(self, message: dict) -> None:
        """Process a single SQS message.
        
        Args:
            message: SQS message dictionary
        """
        message_id = message.get('MessageId', 'unknown')
        receipt_handle = message.get('ReceiptHandle')
        
        self._log(f"Processing message: {message_id}")
        self.structured_logger.info("Processing message", message_id=message_id)
        
        try:
            # Parse job from SQS message
            job = self._parse_job_from_message(message)
            self._log(f"Parsed job: {job.id} - {job.command}")
            self.structured_logger.info(
                "Job parsed from message",
                job_id=job.id,
                command=job.command,
                state=job.state.value,
                attempts=job.attempts
            )
            
            # Track current job for graceful shutdown
            self.current_job = job
            self.current_receipt_handle = receipt_handle
            
            # Execute the job
            success, output, error = self._execute_job(job)
            
            # Handle job completion
            self._handle_job_completion(job, receipt_handle, success, output, error)
            
        except Exception as e:
            self._log(f"Error processing message {message_id}: {e}")
            self.structured_logger.error(
                "Message processing error",
                message_id=message_id,
                error=str(e)
            )
        finally:
            # Clear current job tracking
            self.current_job = None
            self.current_receipt_handle = None
    
    def _parse_job_from_message(self, message: dict) -> Job:
        """Parse job information from SQS message.
        
        Args:
            message: SQS message dictionary
            
        Returns:
            Job: Job instance with full details from DynamoDB
        """
        # Parse message body
        body = json.loads(message['Body'])
        job_id = body['id']
        
        # Fetch full job details from DynamoDB
        job = self.dynamodb_client.get_job(job_id)
        
        if not job:
            raise ValueError(f"Job {job_id} not found in DynamoDB")
        
        return job
    
    def _execute_job(self, job: Job) -> Tuple[bool, str, str]:
        """Execute a job command using subprocess.
        
        Args:
            job: Job instance to execute
            
        Returns:
            Tuple[bool, str, str]: (success, stdout, stderr)
        """
        self._log(f"Executing job {job.id}: {job.command}")
        self.structured_logger.info(
            "Job execution started",
            job_id=job.id,
            command=job.command,
            attempts=job.attempts
        )
        
        # Track execution start time for metrics
        start_time = datetime.utcnow()
        
        # Idempotency check: Fetch current job state from DynamoDB
        # This handles race conditions where multiple workers might receive the same message
        current_job = self.dynamodb_client.get_job(job.id)
        
        if not current_job:
            error_msg = f"Job {job.id} not found in DynamoDB during execution"
            self._log(f"Warning: {error_msg}")
            return False, '', error_msg
        
        # Skip execution if job is already completed
        if current_job.state == JobState.COMPLETED:
            self._log(f"Job {job.id} is already completed, skipping execution (idempotency)")
            return True, current_job.output or '', ''
        
        # Skip execution if job is currently being processed by another worker
        if current_job.state == JobState.PROCESSING:
            self._log(f"Job {job.id} is already being processed by another worker, skipping")
            # Return false to avoid deleting the message, let visibility timeout handle it
            return False, '', 'Job already being processed by another worker'
        
        # Update job state to processing in DynamoDB with atomic transition
        # Use expected_state to ensure we only transition from PENDING or FAILED
        success = self.dynamodb_client.update_job_state(
            job_id=job.id,
            state=JobState.PROCESSING,
            attempts=job.attempts,
            expected_state=current_job.state if current_job.state in [JobState.PENDING, JobState.FAILED] else None
        )
        
        if not success:
            # State transition failed - job may have been picked up by another worker
            self._log(f"Failed to transition job {job.id} to PROCESSING (race condition detected)")
            return False, '', 'Failed to acquire job for processing (race condition)'
        
        job.state = JobState.PROCESSING
        
        try:
            # Execute command with timeout
            result = subprocess.run(
                job.command,
                shell=True,
                capture_output=True,
                timeout=self.config.max_runtime,
                text=True
            )
            
            # Calculate execution time
            end_time = datetime.utcnow()
            duration_ms = (end_time - start_time).total_seconds() * 1000
            
            # Check exit code
            success = result.returncode == 0
            stdout = result.stdout
            stderr = result.stderr
            
            self._log(f"Job {job.id} completed with exit code {result.returncode} in {duration_ms:.2f}ms")
            self.structured_logger.info(
                "Job execution completed",
                job_id=job.id,
                exit_code=result.returncode,
                duration_ms=duration_ms,
                success=success
            )
            
            # Emit execution time metric
            try:
                state = 'completed' if success else 'failed'
                self.metrics_client.emit_job_execution_time(
                    job_id=job.id,
                    worker_id=self.worker_id,
                    duration_ms=duration_ms,
                    state=state
                )
            except Exception as e:
                self._log(f"Warning: Failed to emit execution time metric: {e}")
            
            return success, stdout, stderr
            
        except subprocess.TimeoutExpired as e:
            # Handle timeout
            error_msg = f"Command exceeded timeout of {self.config.max_runtime} seconds"
            self._log(f"Job {job.id} timed out: {error_msg}")
            
            # Calculate execution time
            end_time = datetime.utcnow()
            duration_ms = (end_time - start_time).total_seconds() * 1000
            
            self.structured_logger.warning(
                "Job execution timeout",
                job_id=job.id,
                timeout_seconds=self.config.max_runtime,
                duration_ms=duration_ms
            )
            
            # Emit execution time metric for timeout
            try:
                self.metrics_client.emit_job_execution_time(
                    job_id=job.id,
                    worker_id=self.worker_id,
                    duration_ms=duration_ms,
                    state='failed'
                )
            except Exception as ex:
                self._log(f"Warning: Failed to emit execution time metric: {ex}")
            
            # Capture any output that was generated before timeout
            stdout = e.stdout.decode('utf-8') if e.stdout else ''
            stderr = e.stderr.decode('utf-8') if e.stderr else ''
            
            return False, stdout, f"{error_msg}\n{stderr}"
            
        except Exception as e:
            # Handle other execution errors
            error_msg = f"Execution error: {str(e)}"
            self._log(f"Job {job.id} failed: {error_msg}")
            
            # Calculate execution time
            end_time = datetime.utcnow()
            duration_ms = (end_time - start_time).total_seconds() * 1000
            
            self.structured_logger.error(
                "Job execution error",
                job_id=job.id,
                error=str(e),
                duration_ms=duration_ms
            )
            
            # Emit execution time metric for error
            try:
                self.metrics_client.emit_job_execution_time(
                    job_id=job.id,
                    worker_id=self.worker_id,
                    duration_ms=duration_ms,
                    state='failed'
                )
            except ex:
                self._log(f"Warning: Failed to emit execution time metric: {ex}")
            
            return False, '', error_msg
    
    def _handle_job_completion(
        self,
        job: Job,
        receipt_handle: str,
        success: bool,
        output: str,
        error: str
    ) -> None:
        """Handle job completion - update state and send logs.
        
        Args:
            job: Job instance
            receipt_handle: SQS message receipt handle
            success: Whether job succeeded (exit code 0)
            output: Job stdout
            error: Job stderr or error message
        """
        # Send job output to CloudWatch Logs
        self._send_job_logs(job.id, output, error)
        
        if success:
            # Job succeeded
            self._log(f"Job {job.id} completed successfully")
            self.structured_logger.info(
                "Job completed successfully",
                job_id=job.id,
                attempts=job.attempts
            )
            
            # Emit JobsCompleted metric
            try:
                self.metrics_client.emit_job_completed(
                    job_id=job.id,
                    worker_id=self.worker_id
                )
            except Exception as e:
                self._log(f"Warning: Failed to emit JobsCompleted metric: {e}")
            
            # Update DynamoDB state to completed with atomic transition
            success = self.dynamodb_client.update_job_state(
                job_id=job.id,
                state=JobState.COMPLETED,
                attempts=job.attempts,
                output=output[:1000] if output else None,  # Limit output size
                error=None,
                expected_state=JobState.PROCESSING
            )
            
            if not success:
                self._log(f"Warning: Failed to update job {job.id} to COMPLETED (may have been updated by another process)")
                # Continue anyway - the job succeeded, so we should delete the message
            
            # Delete message from SQS
            self.sqs_client.delete_message(receipt_handle)
            self._log(f"Job {job.id} message deleted from queue")
            
        else:
            # Job failed
            self._log(f"Job {job.id} failed")
            self.structured_logger.warning(
                "Job failed",
                job_id=job.id,
                attempts=job.attempts,
                error=error[:200] if error else None
            )
            
            # Emit JobsFailed metric
            try:
                self.metrics_client.emit_job_failed(
                    job_id=job.id,
                    worker_id=self.worker_id,
                    state='failed'
                )
            except Exception as e:
                self._log(f"Warning: Failed to emit JobsFailed metric: {e}")
            
            # Update job with error information
            job.error = error[:1000] if error else "Unknown error"  # Limit error size
            
            # Increment attempts
            job.attempts += 1
            
            # Handle retry logic (will be implemented in subtask 7.4)
            self._handle_job_retry(job, receipt_handle)
    
    def _send_job_logs(self, job_id: str, output: str, error: str) -> None:
        """Send job output to CloudWatch Logs.
        
        Args:
            job_id: Job identifier
            output: Job stdout
            error: Job stderr or error message
        """
        try:
            log_stream_name = f"job-{job_id}"
            
            # Create log stream for this job
            self.cloudwatch_client.create_log_stream(log_stream_name)
            
            # Prepare log messages
            messages = []
            
            if output:
                messages.append(f"=== STDOUT ===\n{output}")
            
            if error:
                messages.append(f"=== STDERR ===\n{error}")
            
            if not messages:
                messages.append("No output captured")
            
            # Send logs to CloudWatch
            self.cloudwatch_client.put_log_events(log_stream_name, messages)
            self._log(f"Job {job_id} logs sent to CloudWatch")
            
        except Exception as e:
            self._log(f"Warning: Failed to send job logs to CloudWatch: {e}")
    
    def _handle_job_retry(self, job: Job, receipt_handle: str) -> None:
        """Handle job retry logic with exponential backoff.
        
        Determines if job should be retried based on attempts and error type.
        If retryable, calculates backoff delay and sets message visibility timeout.
        If not retryable, updates state to dead and lets SQS move to DLQ.
        
        Args:
            job: Failed job instance
            receipt_handle: SQS message receipt handle
        """
        # Check if job should be retried
        if should_retry(job, self.config):
            # Job is retryable - calculate backoff delay
            delay = calculate_backoff_delay(job.attempts, self.config.backoff_base)
            self._log(f"Job {job.id} will be retried (attempt {job.attempts}/{self.config.max_retries}) "
                     f"after {delay} seconds")
            self.structured_logger.info(
                "Job will be retried",
                job_id=job.id,
                attempts=job.attempts,
                max_retries=self.config.max_retries,
                backoff_delay_seconds=delay
            )
            
            # Set message visibility timeout to implement delay
            try:
                self.sqs_client.change_message_visibility(
                    receipt_handle=receipt_handle,
                    visibility_timeout=delay
                )
                self._log(f"Job {job.id} visibility timeout set to {delay} seconds")
            except Exception as e:
                self._log(f"Warning: Failed to set visibility timeout for job {job.id}: {e}")
            
            # Update job state to pending (will be retried) with atomic transition
            success = self.dynamodb_client.update_job_state(
                job_id=job.id,
                state=JobState.PENDING,
                attempts=job.attempts,
                error=job.error,
                expected_state=JobState.PROCESSING
            )
            
            if success:
                self._log(f"Job {job.id} state updated to PENDING for retry")
            else:
                self._log(f"Warning: Failed to update job {job.id} to PENDING (may have been updated by another process)")
            
        else:
            # Job is not retryable - max retries exceeded or non-retryable error
            self._log(f"Job {job.id} will not be retried (attempts={job.attempts}, "
                     f"max_retries={self.config.max_retries})")
            self.structured_logger.warning(
                "Job moved to dead state",
                job_id=job.id,
                attempts=job.attempts,
                max_retries=self.config.max_retries,
                error=job.error[:200] if job.error else None
            )
            
            # Emit JobsFailed metric with dead state
            try:
                self.metrics_client.emit_job_failed(
                    job_id=job.id,
                    worker_id=self.worker_id,
                    state='dead'
                )
            except Exception as e:
                self._log(f"Warning: Failed to emit JobsFailed metric for dead job: {e}")
            
            # Update state to dead with atomic transition
            success = self.dynamodb_client.update_job_state(
                job_id=job.id,
                state=JobState.DEAD,
                attempts=job.attempts,
                error=job.error,
                expected_state=JobState.PROCESSING
            )
            
            if success:
                self._log(f"Job {job.id} state updated to DEAD")
            else:
                self._log(f"Warning: Failed to update job {job.id} to DEAD (may have been updated by another process)")
            
            # Note: We don't delete the message here. SQS will automatically
            # move it to DLQ based on the redrive policy when it becomes
            # visible again and exceeds maxReceiveCount.
            # We just let the message visibility timeout expire naturally.


def main():
    """Main entry point for worker process."""
    # Get configuration from environment variables
    queue_url = os.environ.get('QUEUECTL_QUEUE_URL')
    table_name = os.environ.get('QUEUECTL_TABLE_NAME', 'queuectl-jobs')
    log_group_name = os.environ.get('QUEUECTL_LOG_GROUP', '/queuectl/workers')
    
    if not queue_url:
        print("Error: QUEUECTL_QUEUE_URL environment variable is required")
        sys.exit(1)
    
    # Create and run worker
    worker = Worker(queue_url, table_name, log_group_name)
    worker.run()


if __name__ == '__main__':
    main()
