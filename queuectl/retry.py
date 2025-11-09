"""Retry logic and error handling for job execution."""

import random
from typing import Optional
from queuectl.models.job import Job, JobState
from queuectl.models.config import QueueConfig
from queuectl.aws.dynamodb_client import DynamoDBClient
from queuectl.aws.sqs_client import SQSClient


def calculate_backoff_delay(attempts: int, base: int) -> int:
    """Calculate exponential backoff delay with jitter.
    
    Uses the formula: base^attempts + random jitter (0-10% of delay)
    to prevent thundering herd problem.
    
    Args:
        attempts: Number of attempts made (0-indexed)
        base: Base value for exponential calculation
        
    Returns:
        int: Delay in seconds with jitter applied
        
    Examples:
        >>> calculate_backoff_delay(0, 2)  # 2^0 = 1 second + jitter
        >>> calculate_backoff_delay(3, 2)  # 2^3 = 8 seconds + jitter
        >>> calculate_backoff_delay(5, 2)  # 2^5 = 32 seconds + jitter
    """
    # Calculate base delay
    delay = base ** attempts
    
    # Add random jitter (0-10% of delay)
    jitter = random.uniform(0, delay * 0.1)
    
    return int(delay + jitter)


def should_retry(job: Job, config: QueueConfig) -> bool:
    """Determine if a job should be retried based on attempts and error type.
    
    Checks if the job has exceeded max retry attempts and detects
    non-retryable errors such as permission issues or invalid syntax.
    
    Args:
        job: Job instance with error information
        config: Configuration with max_retries setting
        
    Returns:
        bool: True if job should be retried, False otherwise
    """
    # Check if max retries exceeded
    if job.attempts >= config.max_retries:
        return False
    
    # Check for non-retryable errors
    if job.error:
        error_lower = job.error.lower()
        
        # Permission errors are not retryable
        if any(keyword in error_lower for keyword in [
            'permission denied',
            'access denied',
            'unauthorized',
            'forbidden',
            'accessdenied'
        ]):
            return False
        
        # Invalid syntax/command errors are not retryable
        if any(keyword in error_lower for keyword in [
            'command not found',
            'no such file or directory',
            'syntax error',
            'invalid syntax',
            'bad command'
        ]):
            return False
    
    return True


def handle_job_failure(
    job: Job,
    receipt_handle: str,
    config: QueueConfig,
    dynamodb_client: DynamoDBClient,
    sqs_client: SQSClient
) -> None:
    """Orchestrate retry or DLQ movement for a failed job.
    
    This function determines whether a job should be retried based on
    attempts and error type. If retryable, it calculates backoff delay
    and sets message visibility timeout. If not retryable, it updates
    the job state to dead and lets SQS move the message to DLQ.
    
    Args:
        job: Failed job instance
        receipt_handle: SQS message receipt handle
        config: Configuration with retry settings
        dynamodb_client: DynamoDB client for state updates
        sqs_client: SQS client for visibility timeout changes
    """
    # Increment attempts
    job.attempts += 1
    
    # Determine if job should be retried
    if should_retry(job, config):
        # Calculate backoff delay
        delay = calculate_backoff_delay(job.attempts, config.backoff_base)
        
        # Set message visibility timeout to implement delay
        sqs_client.change_message_visibility(
            receipt_handle=receipt_handle,
            visibility_timeout=delay
        )
        
        # Update job state to pending (will be retried)
        job.state = JobState.PENDING
        success = dynamodb_client.update_job_state(
            job_id=job.id,
            state=JobState.PENDING,
            attempts=job.attempts,
            error=job.error
        )
        # Note: If update fails due to state transition, we continue anyway
        # as the visibility timeout has been set
    else:
        # Max retries exceeded or non-retryable error
        # Update state to dead and let SQS redrive policy move to DLQ
        job.state = JobState.DEAD
        success = dynamodb_client.update_job_state(
            job_id=job.id,
            state=JobState.DEAD,
            attempts=job.attempts,
            error=job.error
        )
        # Note: If update fails due to state transition, we continue anyway
        
        # Note: We don't delete the message here. SQS will automatically
        # move it to DLQ based on the redrive policy when it becomes
        # visible again and exceeds maxReceiveCount.
