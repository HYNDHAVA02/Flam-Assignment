"""Unit tests for core data models."""

import pytest
from datetime import datetime
from unittest.mock import Mock, MagicMock, patch
from queuectl.models.job import Job, JobState
from queuectl.models.config import QueueConfig


class TestJobModel:
    """Tests for Job data model."""
    
    def create_job(self, **kwargs):
        """Helper to create a test job with defaults."""
        defaults = {
            'id': 'test-job-1',
            'command': 'echo hello',
            'state': JobState.PENDING,
            'attempts': 0,
            'max_retries': 3,
            'created_at': datetime(2025, 11, 9, 10, 30, 0),
            'updated_at': datetime(2025, 11, 9, 10, 30, 0),
        }
        defaults.update(kwargs)
        return Job(**defaults)
    
    def test_job_creation(self):
        """Test basic job creation."""
        job = self.create_job()
        assert job.id == 'test-job-1'
        assert job.command == 'echo hello'
        assert job.state == JobState.PENDING
        assert job.attempts == 0
        assert job.max_retries == 3
    
    def test_job_to_dynamodb_item(self):
        """Test Job serialization to DynamoDB format."""
        job = self.create_job(
            output='test output',
            error='test error'
        )
        
        item = job.to_dynamodb_item()
        
        assert item['id'] == 'test-job-1'
        assert item['command'] == 'echo hello'
        assert item['state'] == 'pending'
        assert item['attempts'] == 0
        assert item['max_retries'] == 3
        assert item['created_at'] == '2025-11-09T10:30:00'
        assert item['updated_at'] == '2025-11-09T10:30:00'
        assert item['output'] == 'test output'
        assert item['error'] == 'test error'
    
    def test_job_to_dynamodb_item_without_optional_fields(self):
        """Test Job serialization without optional fields."""
        job = self.create_job()
        
        item = job.to_dynamodb_item()
        
        assert item['output'] == ''
        assert item['error'] == ''
    
    def test_job_from_dynamodb_item(self):
        """Test Job deserialization from DynamoDB format."""
        item = {
            'id': 'test-job-2',
            'command': 'python script.py',
            'state': 'processing',
            'attempts': 2,
            'max_retries': 5,
            'created_at': '2025-11-09T10:30:00',
            'updated_at': '2025-11-09T10:35:00',
            'output': 'script output',
            'error': 'script error'
        }
        
        job = Job.from_dynamodb_item(item)
        
        assert job.id == 'test-job-2'
        assert job.command == 'python script.py'
        assert job.state == JobState.PROCESSING
        assert job.attempts == 2
        assert job.max_retries == 5
        assert job.created_at == datetime(2025, 11, 9, 10, 30, 0)
        assert job.updated_at == datetime(2025, 11, 9, 10, 35, 0)
        assert job.output == 'script output'
        assert job.error == 'script error'
    
    def test_job_from_dynamodb_item_without_optional_fields(self):
        """Test Job deserialization without optional fields."""
        item = {
            'id': 'test-job-3',
            'command': 'ls -la',
            'state': 'completed',
            'attempts': 1,
            'max_retries': 3,
            'created_at': '2025-11-09T10:30:00',
            'updated_at': '2025-11-09T10:31:00'
        }
        
        job = Job.from_dynamodb_item(item)
        
        assert job.output is None
        assert job.error is None
    
    def test_job_to_sqs_message(self):
        """Test Job serialization to SQS message format."""
        job = self.create_job()
        
        message = job.to_sqs_message()
        
        assert message['id'] == 'test-job-1'
        assert message['command'] == 'echo hello'
        assert message['created_at'] == '2025-11-09T10:30:00'
        assert 'state' not in message  # State not included in SQS message
        assert 'attempts' not in message
    
    def test_job_from_sqs_message_dict(self):
        """Test Job deserialization from SQS message (dict format)."""
        message = {
            'id': 'test-job-4',
            'command': 'sleep 5',
            'created_at': '2025-11-09T11:00:00'
        }
        
        job = Job.from_sqs_message(message)
        
        assert job.id == 'test-job-4'
        assert job.command == 'sleep 5'
        assert job.state == JobState.PENDING
        assert job.attempts == 0
        assert job.max_retries == 3  # Default value
        assert job.created_at == datetime(2025, 11, 9, 11, 0, 0)
        assert job.updated_at == datetime(2025, 11, 9, 11, 0, 0)
    
    def test_job_from_sqs_message_json_string(self):
        """Test Job deserialization from SQS message (JSON string format)."""
        import json
        message_str = json.dumps({
            'id': 'test-job-5',
            'command': 'echo test',
            'created_at': '2025-11-09T12:00:00'
        })
        
        job = Job.from_sqs_message(message_str)
        
        assert job.id == 'test-job-5'
        assert job.command == 'echo test'
        assert job.state == JobState.PENDING
    
    def test_job_state_enum_values(self):
        """Test JobState enum has all expected values."""
        assert JobState.PENDING.value == 'pending'
        assert JobState.PROCESSING.value == 'processing'
        assert JobState.COMPLETED.value == 'completed'
        assert JobState.FAILED.value == 'failed'
        assert JobState.DEAD.value == 'dead'
    
    def test_job_roundtrip_dynamodb(self):
        """Test Job can be serialized and deserialized to/from DynamoDB."""
        original_job = self.create_job(
            state=JobState.COMPLETED,
            attempts=2,
            output='success',
            error=None
        )
        
        item = original_job.to_dynamodb_item()
        restored_job = Job.from_dynamodb_item(item)
        
        assert restored_job.id == original_job.id
        assert restored_job.command == original_job.command
        assert restored_job.state == original_job.state
        assert restored_job.attempts == original_job.attempts
        assert restored_job.max_retries == original_job.max_retries
        assert restored_job.output == original_job.output


class TestQueueConfig:
    """Tests for QueueConfig model."""
    
    def create_config(self, **kwargs):
        """Helper to create a test config with defaults."""
        defaults = {
            'max_retries': 3,
            'backoff_base': 2,
            'poll_interval': 5,
            'worker_count': 3,
            'visibility_timeout': 300,
            'max_runtime': 3600
        }
        defaults.update(kwargs)
        return QueueConfig(**defaults)
    
    def test_config_creation(self):
        """Test basic config creation."""
        config = self.create_config()
        assert config.max_retries == 3
        assert config.backoff_base == 2
        assert config.poll_interval == 5
        assert config.worker_count == 3
        assert config.visibility_timeout == 300
        assert config.max_runtime == 3600
    
    @patch('boto3.client')
    def test_load_from_ssm(self, mock_boto_client):
        """Test loading configuration from SSM Parameter Store."""
        # Mock SSM client
        mock_ssm = Mock()
        mock_boto_client.return_value = mock_ssm
        
        # Mock SSM response
        mock_ssm.get_parameters.return_value = {
            'Parameters': [
                {'Name': '/queuectl/max_retries', 'Value': '5'},
                {'Name': '/queuectl/backoff_base', 'Value': '3'},
                {'Name': '/queuectl/poll_interval', 'Value': '10'},
                {'Name': '/queuectl/worker_count', 'Value': '4'},
                {'Name': '/queuectl/visibility_timeout', 'Value': '600'},
                {'Name': '/queuectl/max_runtime', 'Value': '7200'}
            ]
        }
        
        # Load config
        config = QueueConfig.load_from_ssm()
        
        # Verify values
        assert config.max_retries == 5
        assert config.backoff_base == 3
        assert config.poll_interval == 10
        assert config.worker_count == 4
        assert config.visibility_timeout == 600
        assert config.max_runtime == 7200
        
        # Verify SSM was called correctly
        mock_ssm.get_parameters.assert_called_once()
        call_args = mock_ssm.get_parameters.call_args
        assert '/queuectl/max_retries' in call_args[1]['Names']
        assert '/queuectl/backoff_base' in call_args[1]['Names']
    
    def test_load_from_ssm_with_provided_client(self):
        """Test loading configuration with provided SSM client."""
        # Mock SSM client
        mock_ssm = Mock()
        mock_ssm.get_parameters.return_value = {
            'Parameters': [
                {'Name': '/queuectl/max_retries', 'Value': '3'},
                {'Name': '/queuectl/backoff_base', 'Value': '2'},
                {'Name': '/queuectl/poll_interval', 'Value': '5'},
                {'Name': '/queuectl/worker_count', 'Value': '3'},
                {'Name': '/queuectl/visibility_timeout', 'Value': '300'},
                {'Name': '/queuectl/max_runtime', 'Value': '3600'}
            ]
        }
        
        # Load config with provided client
        config = QueueConfig.load_from_ssm(ssm_client=mock_ssm)
        
        assert config.max_retries == 3
        mock_ssm.get_parameters.assert_called_once()
    
    def test_save_to_ssm(self):
        """Test saving configuration to SSM Parameter Store."""
        config = self.create_config(
            max_retries=5,
            backoff_base=3
        )
        
        # Mock SSM client
        mock_ssm = Mock()
        
        # Save config
        config.save_to_ssm(ssm_client=mock_ssm)
        
        # Verify SSM put_parameter was called for each parameter
        assert mock_ssm.put_parameter.call_count == 6
        
        # Verify specific calls
        calls = mock_ssm.put_parameter.call_args_list
        call_params = {call[1]['Name']: call[1]['Value'] for call in calls}
        
        assert call_params['/queuectl/max_retries'] == '5'
        assert call_params['/queuectl/backoff_base'] == '3'
        assert call_params['/queuectl/poll_interval'] == '5'
        assert call_params['/queuectl/worker_count'] == '3'
        assert call_params['/queuectl/visibility_timeout'] == '300'
        assert call_params['/queuectl/max_runtime'] == '3600'
        
        # Verify overwrite flag
        for call in calls:
            assert call[1]['Overwrite'] is True
            assert call[1]['Type'] == 'String'
    
    def test_should_refresh_no_last_refresh(self):
        """Test should_refresh returns True when never refreshed."""
        config = self.create_config()
        assert config.should_refresh() is True
    
    def test_should_refresh_recent_refresh(self):
        """Test should_refresh returns False when recently refreshed."""
        from datetime import timedelta
        
        config = self.create_config()
        config._last_refresh = datetime.now()
        
        assert config.should_refresh() is False
    
    def test_should_refresh_stale_cache(self):
        """Test should_refresh returns True when cache is stale."""
        from datetime import timedelta
        
        config = self.create_config()
        config._last_refresh = datetime.now() - timedelta(minutes=6)
        
        assert config.should_refresh() is True
    
    def test_refresh_if_needed_no_refresh(self):
        """Test refresh_if_needed returns same instance when cache is fresh."""
        config = self.create_config()
        config._last_refresh = datetime.now()
        
        result = config.refresh_if_needed()
        
        assert result is config
    
    @patch('boto3.client')
    def test_refresh_if_needed_with_refresh(self, mock_boto_client):
        """Test refresh_if_needed loads new config when cache is stale."""
        from datetime import timedelta
        
        # Create stale config
        config = self.create_config()
        config._last_refresh = datetime.now() - timedelta(minutes=6)
        
        # Mock SSM client
        mock_ssm = Mock()
        mock_boto_client.return_value = mock_ssm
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
        result = config.refresh_if_needed()
        
        # Should return new instance with updated values
        assert result is not config
        assert result.max_retries == 10
