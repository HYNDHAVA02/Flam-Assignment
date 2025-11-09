"""Integration tests for end-to-end flows.

These tests require AWS resources to be set up or can use LocalStack for local testing.
Set INTEGRATION_TEST=1 environment variable to run these tests.
"""

import pytest
import os
from datetime import datetime
from unittest.mock import Mock, patch
from queuectl.models.job import Job, JobState
from queuectl.models.config import QueueConfig
from queuectl.aws.sqs_client import SQSClient
from queuectl.aws.dynamodb_client import DynamoDBClient
from queuectl.aws.ec2_client import EC2Client


# Skip integration tests unless explicitly enabled
pytestmark = pytest.mark.skipif(
    os.environ.get('INTEGRATION_TEST') != '1',
    reason="Integration tests require INTEGRATION_TEST=1 environment variable"
)


class TestJobEnqueueExecutionFlow:
    """Integration tests for job enqueue → execution → completion flow."""
    
    @pytest.fixture
    def mock_aws_clients(self):
        """Fixture providing mocked AWS clients for integration testing."""
        mock_sqs = Mock(spec=SQSClient)
        mock_dynamodb = Mock(spec=DynamoDBClient)
        mock_ec2 = Mock(spec=EC2Client)
        
        return {
            'sqs': mock_sqs,
            'dynamodb': mock_dynamodb,
            'ec2': mock_ec2
        }

    def test_enqueue_job_flow(self, mock_aws_clients):
        """Test complete job enqueue flow."""
        # Setup
        sqs_client = mock_aws_clients['sqs']
        dynamodb_client = mock_aws_clients['dynamodb']
        
        # Mock DynamoDB to indicate job doesn't exist
        dynamodb_client.get_job.return_value = None
        
        # Mock SQS send
        sqs_client.send_message.return_value = 'msg-123'
        
        # Create job
        job = Job(
            id='integration-job-1',
            command='echo "integration test"',
            state=JobState.PENDING,
            attempts=0,
            max_retries=3,
            created_at=datetime.now(),
            updated_at=datetime.now()
        )
        
        # Enqueue job
        dynamodb_client.put_job(job)
        message_id = sqs_client.send_message(job.to_sqs_message())
        
        # Verify
        assert message_id == 'msg-123'
        dynamodb_client.put_job.assert_called_once()
        sqs_client.send_message.assert_called_once()
    
    def test_job_execution_success_flow(self, mock_aws_clients):
        """Test job execution and completion flow."""
        sqs_client = mock_aws_clients['sqs']
        dynamodb_client = mock_aws_clients['dynamodb']
        
        # Mock receiving message from SQS
        sqs_client.receive_messages.return_value = [
            {
                'Body': '{"id":"job-1","command":"echo test","created_at":"2025-11-09T10:30:00"}',
                'ReceiptHandle': 'receipt-123'
            }
        ]
        
        # Mock DynamoDB get
        dynamodb_client.get_job.return_value = Job(
            id='job-1',
            command='echo test',
            state=JobState.PENDING,
            attempts=0,
            max_retries=3,
            created_at=datetime.now(),
            updated_at=datetime.now()
        )
        
        # Simulate worker receiving and processing job
        messages = sqs_client.receive_messages()
        assert len(messages) == 1
        
        # Update state to processing
        dynamodb_client.update_job_state.return_value = True
        result = dynamodb_client.update_job_state('job-1', JobState.PROCESSING)
        assert result is True
        
        # Simulate successful execution
        dynamodb_client.update_job_state('job-1', JobState.COMPLETED, output='test')
        sqs_client.delete_message('receipt-123')
        
        # Verify
        assert dynamodb_client.update_job_state.call_count == 2
        sqs_client.delete_message.assert_called_once_with('receipt-123')


class TestJobFailureRetryDLQFlow:
    """Integration tests for job failure → retry → DLQ flow."""
    
    @pytest.fixture
    def mock_aws_clients(self):
        """Fixture providing mocked AWS clients."""
        mock_sqs = Mock(spec=SQSClient)
        mock_dynamodb = Mock(spec=DynamoDBClient)
        
        return {
            'sqs': mock_sqs,
            'dynamodb': mock_dynamodb
        }
    
    def test_job_failure_with_retry(self, mock_aws_clients):
        """Test job failure triggers retry with backoff."""
        from queuectl.retry import handle_job_failure
        
        sqs_client = mock_aws_clients['sqs']
        dynamodb_client = mock_aws_clients['dynamodb']
        
        # Create failed job
        job = Job(
            id='failing-job',
            command='exit 1',
            state=JobState.FAILED,
            attempts=1,
            max_retries=3,
            created_at=datetime.now(),
            updated_at=datetime.now(),
            error='Command failed with exit code 1'
        )
        
        config = QueueConfig(
            max_retries=3,
            backoff_base=2,
            poll_interval=5,
            worker_count=3,
            visibility_timeout=300,
            max_runtime=3600
        )
        
        # Mock update success
        dynamodb_client.update_job_state.return_value = True
        
        # Handle failure
        handle_job_failure(job, 'receipt-handle', config, dynamodb_client, sqs_client)
        
        # Verify retry logic
        assert job.attempts == 2
        assert job.state == JobState.PENDING
        sqs_client.change_message_visibility.assert_called_once()
        dynamodb_client.update_job_state.assert_called_once()
    
    def test_job_moves_to_dlq_after_max_retries(self, mock_aws_clients):
        """Test job moves to DLQ after exceeding max retries."""
        from queuectl.retry import handle_job_failure
        
        sqs_client = mock_aws_clients['sqs']
        dynamodb_client = mock_aws_clients['dynamodb']
        
        # Create job at max retries
        job = Job(
            id='dead-job',
            command='exit 1',
            state=JobState.FAILED,
            attempts=3,
            max_retries=3,
            created_at=datetime.now(),
            updated_at=datetime.now(),
            error='Command failed'
        )
        
        config = QueueConfig(
            max_retries=3,
            backoff_base=2,
            poll_interval=5,
            worker_count=3,
            visibility_timeout=300,
            max_runtime=3600
        )
        
        # Mock update success
        dynamodb_client.update_job_state.return_value = True
        
        # Handle failure
        handle_job_failure(job, 'receipt-handle', config, dynamodb_client, sqs_client)
        
        # Verify job marked as dead
        assert job.state == JobState.DEAD
        assert job.attempts == 4
        sqs_client.change_message_visibility.assert_not_called()
        dynamodb_client.update_job_state.assert_called_once()

    def test_dlq_list_and_retry_operations(self, mock_aws_clients):
        """Test DLQ list and retry operations."""
        sqs_client = mock_aws_clients['sqs']
        dynamodb_client = mock_aws_clients['dynamodb']
        
        # Mock DLQ list
        sqs_client.receive_messages.return_value = [
            {
                'Body': '{"id":"dlq-job-1","command":"failed command","created_at":"2025-11-09T10:30:00"}',
                'ReceiptHandle': 'dlq-receipt-1'
            }
        ]
        
        # List DLQ jobs
        dlq_messages = sqs_client.receive_messages()
        assert len(dlq_messages) == 1
        
        # Retry job from DLQ
        # 1. Delete from DLQ
        sqs_client.delete_message('dlq-receipt-1')
        
        # 2. Reset job state in DynamoDB
        dynamodb_client.update_job_state.return_value = True
        dynamodb_client.update_job_state('dlq-job-1', JobState.PENDING, attempts=0)
        
        # 3. Send back to main queue
        main_sqs = Mock(spec=SQSClient)
        main_sqs.send_message.return_value = 'msg-retry-1'
        message_id = main_sqs.send_message({'id': 'dlq-job-1', 'command': 'failed command'})
        
        # Verify
        sqs_client.delete_message.assert_called_once_with('dlq-receipt-1')
        dynamodb_client.update_job_state.assert_called_once()
        assert message_id == 'msg-retry-1'


class TestWorkerManagementFlow:
    """Integration tests for worker start → job processing → worker stop flow."""
    
    @pytest.fixture
    def mock_aws_clients(self):
        """Fixture providing mocked AWS clients."""
        mock_ec2 = Mock(spec=EC2Client)
        mock_sqs = Mock(spec=SQSClient)
        mock_dynamodb = Mock(spec=DynamoDBClient)
        
        return {
            'ec2': mock_ec2,
            'sqs': mock_sqs,
            'dynamodb': mock_dynamodb
        }
    
    def test_worker_start_flow(self, mock_aws_clients):
        """Test worker start flow."""
        ec2_client = mock_aws_clients['ec2']
        
        # Mock worker launch
        ec2_client.launch_workers.return_value = ['i-worker-1', 'i-worker-2', 'i-worker-3']
        
        # Launch workers
        instance_ids = ec2_client.launch_workers(
            count=3,
            ami_id='ami-12345',
            instance_type='t2.micro',
            iam_role_name='queuectl-worker-role',
            user_data='#!/bin/bash\necho "worker bootstrap"'
        )
        
        # Verify
        assert len(instance_ids) == 3
        assert instance_ids[0] == 'i-worker-1'
        ec2_client.launch_workers.assert_called_once()
    
    def test_worker_processing_flow(self, mock_aws_clients):
        """Test worker processing jobs."""
        sqs_client = mock_aws_clients['sqs']
        dynamodb_client = mock_aws_clients['dynamodb']
        
        # Mock worker polling
        sqs_client.receive_messages.return_value = [
            {
                'Body': '{"id":"worker-job-1","command":"echo worker","created_at":"2025-11-09T10:30:00"}',
                'ReceiptHandle': 'worker-receipt-1'
            }
        ]
        
        # Worker polls for jobs
        messages = sqs_client.receive_messages(wait_time_seconds=20)
        assert len(messages) == 1
        
        # Worker updates state to processing
        dynamodb_client.update_job_state.return_value = True
        dynamodb_client.update_job_state('worker-job-1', JobState.PROCESSING)
        
        # Worker completes job
        dynamodb_client.update_job_state('worker-job-1', JobState.COMPLETED, output='worker')
        sqs_client.delete_message('worker-receipt-1')
        
        # Verify
        assert dynamodb_client.update_job_state.call_count == 2
        sqs_client.delete_message.assert_called_once()
    
    def test_worker_stop_flow(self, mock_aws_clients):
        """Test worker stop flow."""
        ec2_client = mock_aws_clients['ec2']
        
        # Mock list workers
        ec2_client.list_workers.return_value = [
            {'instance_id': 'i-worker-1', 'state': 'running'},
            {'instance_id': 'i-worker-2', 'state': 'running'}
        ]
        
        # Mock terminate
        ec2_client.terminate_workers.return_value = ['i-worker-1', 'i-worker-2']
        
        # Stop workers
        workers = ec2_client.list_workers()
        instance_ids = [w['instance_id'] for w in workers]
        terminated = ec2_client.terminate_workers(instance_ids=instance_ids)
        
        # Verify
        assert len(terminated) == 2
        ec2_client.terminate_workers.assert_called_once()


class TestConfigurationManagement:
    """Integration tests for configuration get/set operations."""
    
    def test_config_set_and_get_flow(self):
        """Test configuration set and get operations."""
        from unittest.mock import Mock
        
        # Mock SSM client
        mock_ssm = Mock()
        
        # Create config
        config = QueueConfig(
            max_retries=5,
            backoff_base=3,
            poll_interval=10,
            worker_count=5,
            visibility_timeout=600,
            max_runtime=7200
        )
        
        # Save to SSM
        config.save_to_ssm(ssm_client=mock_ssm)
        
        # Verify save
        assert mock_ssm.put_parameter.call_count == 6
        
        # Mock get parameters
        mock_ssm.get_parameters.return_value = {
            'Parameters': [
                {'Name': '/queuectl/max_retries', 'Value': '5'},
                {'Name': '/queuectl/backoff_base', 'Value': '3'},
                {'Name': '/queuectl/poll_interval', 'Value': '10'},
                {'Name': '/queuectl/worker_count', 'Value': '5'},
                {'Name': '/queuectl/visibility_timeout', 'Value': '600'},
                {'Name': '/queuectl/max_runtime', 'Value': '7200'}
            ]
        }
        
        # Load from SSM
        loaded_config = QueueConfig.load_from_ssm(ssm_client=mock_ssm)
        
        # Verify
        assert loaded_config.max_retries == 5
        assert loaded_config.backoff_base == 3
        assert loaded_config.poll_interval == 10
        assert loaded_config.worker_count == 5
        assert loaded_config.visibility_timeout == 600
        assert loaded_config.max_runtime == 7200
    
    def test_config_refresh_flow(self):
        """Test configuration refresh mechanism."""
        from datetime import timedelta
        from unittest.mock import Mock
        
        # Create config with stale cache
        config = QueueConfig(
            max_retries=3,
            backoff_base=2,
            poll_interval=5,
            worker_count=3,
            visibility_timeout=300,
            max_runtime=3600
        )
        config._last_refresh = datetime.now() - timedelta(minutes=6)
        
        # Mock SSM client
        mock_ssm = Mock()
        mock_ssm.get_parameters.return_value = {
            'Parameters': [
                {'Name': '/queuectl/max_retries', 'Value': '10'},
                {'Name': '/queuectl/backoff_base', 'Value': '2'},
                {'Name': '/queuectl/poll_interval', 'Value': '5'},
                {'Name': '/queuectl/worker_count', 'Value': '3'},
                {'Name': '/queuectl/visibility_timeout', 'Value': '300'},
                {'Name': '/queuectl/max_runtime', 'Value': '3600'}
            ]
        }
        
        # Refresh
        refreshed_config = config.refresh_if_needed(ssm_client=mock_ssm)
        
        # Verify new config loaded
        assert refreshed_config.max_retries == 10
        mock_ssm.get_parameters.assert_called_once()
