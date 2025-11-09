"""Tests for input validation module."""

import pytest
from queuectl.validation import InputValidator, ValidationError


class TestJobIDValidation:
    """Tests for job ID validation."""
    
    def test_valid_job_ids(self):
        """Test that valid job IDs pass validation."""
        valid_ids = [
            "job1",
            "job-123",
            "job_test",
            "JOB-123_test",
            "a" * 128,  # Max length
        ]
        
        for job_id in valid_ids:
            InputValidator.validate_job_id(job_id)  # Should not raise
    
    def test_empty_job_id(self):
        """Test that empty job ID raises ValidationError."""
        with pytest.raises(ValidationError, match="cannot be empty"):
            InputValidator.validate_job_id("")
    
    def test_job_id_too_long(self):
        """Test that job ID exceeding max length raises ValidationError."""
        long_id = "a" * 129
        with pytest.raises(ValidationError, match="exceeds maximum length"):
            InputValidator.validate_job_id(long_id)
    
    def test_job_id_invalid_characters(self):
        """Test that job ID with invalid characters raises ValidationError."""
        invalid_ids = [
            "job@123",
            "job 123",
            "job.123",
            "job/123",
            "job\\123",
        ]
        
        for job_id in invalid_ids:
            with pytest.raises(ValidationError, match="alphanumeric"):
                InputValidator.validate_job_id(job_id)


class TestCommandValidation:
    """Tests for command validation."""
    
    def test_valid_commands(self):
        """Test that valid commands pass validation."""
        valid_commands = [
            "echo hello",
            "python script.py",
            "ls -la",
            "a" * 4096,  # Max length
        ]
        
        for command in valid_commands:
            InputValidator.validate_command(command)  # Should not raise
    
    def test_empty_command(self):
        """Test that empty command raises ValidationError."""
        with pytest.raises(ValidationError, match="cannot be empty"):
            InputValidator.validate_command("")
    
    def test_whitespace_only_command(self):
        """Test that whitespace-only command raises ValidationError."""
        with pytest.raises(ValidationError, match="cannot be only whitespace"):
            InputValidator.validate_command("   ")
    
    def test_command_too_long(self):
        """Test that command exceeding max length raises ValidationError."""
        long_command = "a" * 4097
        with pytest.raises(ValidationError, match="exceeds maximum length"):
            InputValidator.validate_command(long_command)
    
    def test_dangerous_command_patterns(self):
        """Test that dangerous command patterns raise ValidationError."""
        dangerous_commands = [
            "rm -rf /",
            "dd if=/dev/zero of=/dev/sda",
            "mkfs.ext4 /dev/sda",
        ]
        
        for command in dangerous_commands:
            with pytest.raises(ValidationError, match="dangerous pattern"):
                InputValidator.validate_command(command)
    
    def test_sanitize_command(self):
        """Test command sanitization removes control characters."""
        command_with_nulls = "echo hello\x00world"
        sanitized = InputValidator.sanitize_command(command_with_nulls)
        assert "\x00" not in sanitized
        assert "echo helloworld" == sanitized


class TestConfigParameterValidation:
    """Tests for configuration parameter validation."""
    
    def test_valid_config_parameters(self):
        """Test that valid config parameters pass validation."""
        valid_params = [
            ("max_retries", "5"),
            ("backoff_base", "2"),
            ("poll_interval", "10"),
            ("worker_count", "3"),
            ("visibility_timeout", "300"),
            ("max_runtime", "3600"),
        ]
        
        for param_name, value in valid_params:
            InputValidator.validate_config_parameter(param_name, value)  # Should not raise
    
    def test_invalid_parameter_name(self):
        """Test that invalid parameter name raises ValidationError."""
        with pytest.raises(ValidationError, match="Invalid parameter name"):
            InputValidator.validate_config_parameter("invalid_param", "5")
    
    def test_non_numeric_value(self):
        """Test that non-numeric value raises ValidationError."""
        with pytest.raises(ValidationError, match="must be a valid integer"):
            InputValidator.validate_config_parameter("max_retries", "abc")
    
    def test_value_out_of_range(self):
        """Test that value out of range raises ValidationError."""
        # max_retries range is 0-100
        with pytest.raises(ValidationError, match="must be between"):
            InputValidator.validate_config_parameter("max_retries", "101")
        
        with pytest.raises(ValidationError, match="must be between"):
            InputValidator.validate_config_parameter("max_retries", "-1")


class TestWorkerCountValidation:
    """Tests for worker count validation."""
    
    def test_valid_worker_count(self):
        """Test that valid worker count passes validation."""
        InputValidator.validate_worker_count(1)
        InputValidator.validate_worker_count(10)
        InputValidator.validate_worker_count(100)
    
    def test_zero_worker_count(self):
        """Test that zero worker count raises ValidationError."""
        with pytest.raises(ValidationError, match="must be greater than 0"):
            InputValidator.validate_worker_count(0)
    
    def test_negative_worker_count(self):
        """Test that negative worker count raises ValidationError."""
        with pytest.raises(ValidationError, match="must be greater than 0"):
            InputValidator.validate_worker_count(-1)
    
    def test_excessive_worker_count(self):
        """Test that excessive worker count raises ValidationError."""
        with pytest.raises(ValidationError, match="exceeds maximum"):
            InputValidator.validate_worker_count(101)


class TestInstanceIDValidation:
    """Tests for EC2 instance ID validation."""
    
    def test_valid_instance_ids(self):
        """Test that valid instance IDs pass validation."""
        valid_ids = [
            "i-1234567890abcdef0",
            "i-abcdef12",
        ]
        
        for instance_id in valid_ids:
            InputValidator.validate_instance_id(instance_id)  # Should not raise
    
    def test_invalid_instance_id_format(self):
        """Test that invalid instance ID format raises ValidationError."""
        invalid_ids = [
            "instance-123",
            "i-",
            "i-xyz",
            "12345",
        ]
        
        for instance_id in invalid_ids:
            with pytest.raises(ValidationError, match="Invalid instance ID format"):
                InputValidator.validate_instance_id(instance_id)


class TestAMIIDValidation:
    """Tests for AMI ID validation."""
    
    def test_valid_ami_ids(self):
        """Test that valid AMI IDs pass validation."""
        valid_ids = [
            "ami-1234567890abcdef0",
            "ami-abcdef12",
        ]
        
        for ami_id in valid_ids:
            InputValidator.validate_ami_id(ami_id)  # Should not raise
    
    def test_invalid_ami_id_format(self):
        """Test that invalid AMI ID format raises ValidationError."""
        invalid_ids = [
            "image-123",
            "ami-",
            "ami-xyz",
            "12345",
        ]
        
        for ami_id in invalid_ids:
            with pytest.raises(ValidationError, match="Invalid AMI ID format"):
                InputValidator.validate_ami_id(ami_id)


class TestLimitValidation:
    """Tests for query limit validation."""
    
    def test_valid_limits(self):
        """Test that valid limits pass validation."""
        InputValidator.validate_limit(1)
        InputValidator.validate_limit(100)
        InputValidator.validate_limit(10000)
    
    def test_zero_limit(self):
        """Test that zero limit raises ValidationError."""
        with pytest.raises(ValidationError, match="must be greater than 0"):
            InputValidator.validate_limit(0)
    
    def test_excessive_limit(self):
        """Test that excessive limit raises ValidationError."""
        with pytest.raises(ValidationError, match="exceeds maximum"):
            InputValidator.validate_limit(10001)
