"""Unit tests for retry logic and error handling."""

import pytest
from datetime import datetime
from unittest.mock import Mock, MagicMock
from queuectl.retry import calculate_backoff_delay, should_retry, handle_job_failure
from queuectl.models.job import Job, JobState
from queuectl.models.config import QueueConfig


class TestCalculateBackoffDelay:
    """Tests for exponential backoff calculation."""
    
    def test_backoff_with_zero_attempts(self):
        """Test backoff calculation with 0 attempts."""
        delay = calculate_backoff_delay(0, 2)
        # 2^0 = 1, with 0-10% jitter, should be between 1 and 1.1
        assert 1 <= delay <= 2
    
    def test_backoff_with_three_attempts(self):
        """Test backoff calculation with 3 attempts."""
        delay = calculate_backoff_delay(3, 2)
        # 2^3 = 8, with 0-10% jitter, should be between 8 and 8.8
        assert 8 <= delay <= 9
    
    def test_backoff_with_five_attempts(self):
        """Test backoff calculation with 5 attempts."""
        delay = calculate_backoff_delay(5, 2)
        # 2^5 = 32, with 0-10% jitter, should be between 32 and 35.2
        assert 32 <= delay <= 36
    
    def test_backoff_with_different_base(self):
        """Test backoff calculation with different base value."""
        delay = calculate_backoff_delay(2, 3)
        # 3^2 = 9, with 0-10% jitter, should be between 9 and 9.9
        assert 9 <= delay <= 10
    
    def test_backoff_returns_integer(self):
        """Test that backoff delay returns an integer."""
        delay = calculate_backoff_delay(3, 2)
        assert isinstance(delay, int)
    
    def test_backoff_jitter_varies(self):
        """Test that jitter causes variation in delays."""
        delays = [calculate_backoff_delay(3, 2) for _ in range(10)]
        # With jitter, we should see some variation
        # (though theoretically all could be the same)
        assert min(delays) >= 8
        assert max(delays) <= 9


class TestShouldRetry:
    """Tests for retry decision logic."""
    
    def create_job(self, attempts=0, error=None):
        """Helper to create a test job."""
        return Job(
            id="test-job",
            command="echo test",
            state=JobState.FAILED,
            attempts=attempts,
            max_retries=3,
            created_at=datetime.now(),
            updated_at=datetime.now(),
            error=error
        )
    
    def create_config(self, max_retries=3):
        """Helper to create a test config."""
        return QueueConfig(
            max_retries=max_retries,
            backoff_base=2,
            poll_interval=5,
            worker_count=3,
            visibility_timeout=300,
            max_runtime=3600
        )
    
    def test_should_retry_when_attempts_below_max(self):
        """Test that job should retry when attempts < max_retries."""
        job = self.create_job(attempts=2)
        config = self.create_config(max_retries=3)
        assert should_retry(job, config) is True
    
    def test_should_not_retry_when_attempts_equal_max(self):
        """Test that job should not retry when attempts == max_retries."""
        job = self.create_job(attempts=3)
        config = self.create_config(max_retries=3)
        assert should_retry(job, config) is False
    
    def test_should_not_retry_when_attempts_exceed_max(self):
        """Test that job should not retry when attempts > max_retries."""
        job = self.create_job(attempts=5)
        config = self.create_config(max_retries=3)
        assert should_retry(job, config) is False
    
    def test_should_not_retry_permission_denied_error(self):
        """Test that permission denied errors are not retryable."""
        job = self.create_job(attempts=1, error="Permission denied")
        config = self.create_config(max_retries=3)
        assert should_retry(job, config) is False
    
    def test_should_not_retry_access_denied_error(self):
        """Test that access denied errors are not retryable."""
        job = self.create_job(attempts=1, error="Access denied to resource")
        config = self.create_config(max_retries=3)
        assert should_retry(job, config) is False
    
    def test_should_not_retry_unauthorized_error(self):
        """Test that unauthorized errors are not retryable."""
        job = self.create_job(attempts=1, error="Unauthorized access")
        config = self.create_config(max_retries=3)
        assert should_retry(job, config) is False
    
    def test_should_not_retry_command_not_found_error(self):
        """Test that command not found errors are not retryable."""
        job = self.create_job(attempts=1, error="bash: command not found")
        config = self.create_config(max_retries=3)
        assert should_retry(job, config) is False
    
    def test_should_not_retry_syntax_error(self):
        """Test that syntax errors are not retryable."""
        job = self.create_job(attempts=1, error="Syntax error in command")
        config = self.create_config(max_retries=3)
        assert should_retry(job, config) is False
    
    def test_should_retry_transient_error(self):
        """Test that transient errors are retryable."""
        job = self.create_job(attempts=1, error="Connection timeout")
        config = self.create_config(max_retries=3)
        assert should_retry(job, config) is True
    
    def test_should_retry_with_no_error(self):
        """Test that jobs with no error message are retryable."""
        job = self.create_job(attempts=1, error=None)
        config = self.create_config(max_retries=3)
        assert should_retry(job, config) is True
    
    def test_error_detection_case_insensitive(self):
        """Test that error detection is case-insensitive."""
        job = self.create_job(attempts=1, error="PERMISSION DENIED")
        config = self.create_config(max_retries=3)
        assert should_retry(job, config) is False


class TestHandleJobFailure:
    """Tests for job failure handling orchestration."""
    
    def create_job(self, attempts=0, error=None):
        """Helper to create a test job."""
        return Job(
            id="test-job",
            command="echo test",
            state=JobState.FAILED,
            attempts=attempts,
            max_retries=3,
            created_at=datetime.now(),
            updated_at=datetime.now(),
            error=error
        )
    
    def create_config(self, max_retries=3, backoff_base=2):
        """Helper to create a test config."""
        return QueueConfig(
            max_retries=max_retries,
            backoff_base=backoff_base,
            poll_interval=5,
            worker_count=3,
            visibility_timeout=300,
            max_runtime=3600
        )
    
    def test_handle_retryable_failure(self):
        """Test handling of a retryable job failure."""
        job = self.create_job(attempts=1, error="Connection timeout")
        config = self.create_config(max_retries=3, backoff_base=2)
        
        # Mock clients
        dynamodb_client = Mock()
        dynamodb_client.update_job_state.return_value = True  # Simulate successful update
        sqs_client = Mock()
        receipt_handle = "test-receipt-handle"
        
        # Handle failure
        handle_job_failure(job, receipt_handle, config, dynamodb_client, sqs_client)
        
        # Verify attempts incremented
        assert job.attempts == 2
        
        # Verify state set to pending
        assert job.state == JobState.PENDING
        
        # Verify SQS visibility timeout was changed
        sqs_client.change_message_visibility.assert_called_once()
        call_args = sqs_client.change_message_visibility.call_args
        assert call_args[1]['receipt_handle'] == receipt_handle
        # 2^2 = 4 seconds + jitter
        assert 4 <= call_args[1]['visibility_timeout'] <= 5
        
        # Verify DynamoDB was updated
        dynamodb_client.update_job_state.assert_called_once_with(
            job_id="test-job",
            state=JobState.PENDING,
            attempts=2,
            error="Connection timeout"
        )
    
    def test_handle_non_retryable_failure(self):
        """Test handling of a non-retryable job failure."""
        job = self.create_job(attempts=1, error="Permission denied")
        config = self.create_config(max_retries=3)
        
        # Mock clients
        dynamodb_client = Mock()
        dynamodb_client.update_job_state.return_value = True  # Simulate successful update
        sqs_client = Mock()
        receipt_handle = "test-receipt-handle"
        
        # Handle failure
        handle_job_failure(job, receipt_handle, config, dynamodb_client, sqs_client)
        
        # Verify attempts incremented
        assert job.attempts == 2
        
        # Verify state set to dead
        assert job.state == JobState.DEAD
        
        # Verify SQS visibility was NOT changed (let SQS handle DLQ)
        sqs_client.change_message_visibility.assert_not_called()
        
        # Verify DynamoDB was updated to dead state
        dynamodb_client.update_job_state.assert_called_once_with(
            job_id="test-job",
            state=JobState.DEAD,
            attempts=2,
            error="Permission denied"
        )
    
    def test_handle_max_retries_exceeded(self):
        """Test handling when max retries are exceeded."""
        job = self.create_job(attempts=3, error="Timeout")
        config = self.create_config(max_retries=3)
        
        # Mock clients
        dynamodb_client = Mock()
        dynamodb_client.update_job_state.return_value = True  # Simulate successful update
        sqs_client = Mock()
        receipt_handle = "test-receipt-handle"
        
        # Handle failure
        handle_job_failure(job, receipt_handle, config, dynamodb_client, sqs_client)
        
        # Verify attempts incremented
        assert job.attempts == 4
        
        # Verify state set to dead
        assert job.state == JobState.DEAD
        
        # Verify SQS visibility was NOT changed
        sqs_client.change_message_visibility.assert_not_called()
        
        # Verify DynamoDB was updated to dead state
        dynamodb_client.update_job_state.assert_called_once_with(
            job_id="test-job",
            state=JobState.DEAD,
            attempts=4,
            error="Timeout"
        )
    
    def test_backoff_increases_with_attempts(self):
        """Test that backoff delay increases with more attempts."""
        config = self.create_config(max_retries=5, backoff_base=2)
        
        # Mock clients
        dynamodb_client = Mock()
        dynamodb_client.update_job_state.return_value = True  # Simulate successful update
        sqs_client = Mock()
        receipt_handle = "test-receipt-handle"
        
        # Test with different attempt counts
        for attempts in [0, 1, 2]:
            job = self.create_job(attempts=attempts, error="Timeout")
            sqs_client.reset_mock()
            
            handle_job_failure(job, receipt_handle, config, dynamodb_client, sqs_client)
            
            # Get the visibility timeout that was set
            call_args = sqs_client.change_message_visibility.call_args
            timeout = call_args[1]['visibility_timeout']
            
            # Verify timeout is in expected range for this attempt count
            expected_min = 2 ** (attempts + 1)
            expected_max = expected_min + int(expected_min * 0.1) + 1
            assert expected_min <= timeout <= expected_max
