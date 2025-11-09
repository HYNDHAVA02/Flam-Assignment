"""Input validation utilities for QueueCTL CLI."""

import re
from typing import Any, Optional


class ValidationError(Exception):
    """Exception raised for validation errors."""
    pass


class InputValidator:
    """Input validation utilities for CLI commands."""
    
    # Job ID constraints
    JOB_ID_MAX_LENGTH = 128
    JOB_ID_PATTERN = re.compile(r'^[a-zA-Z0-9_-]+$')
    
    # Command constraints
    COMMAND_MAX_LENGTH = 4096
    
    # Configuration value constraints
    CONFIG_RANGES = {
        'max_retries': (0, 100),
        'backoff_base': (1, 10),
        'poll_interval': (1, 300),
        'worker_count': (1, 100),
        'visibility_timeout': (30, 43200),  # 30 seconds to 12 hours
        'max_runtime': (1, 86400),  # 1 second to 24 hours
    }
    
    # Allowed configuration parameter names
    ALLOWED_CONFIG_PARAMS = set(CONFIG_RANGES.keys())
    
    # Dangerous command patterns to warn about
    DANGEROUS_PATTERNS = [
        r'rm\s+-rf\s+/',  # Recursive delete from root
        r':\(\)\{.*\|.*&\s*\};:',  # Fork bomb
        r'dd\s+if=/dev/zero',  # Disk fill
        r'mkfs\.',  # Format filesystem
    ]
    
    @classmethod
    def validate_job_id(cls, job_id: str) -> None:
        """Validate job ID format.
        
        Args:
            job_id: Job identifier to validate
            
        Raises:
            ValidationError: If job ID is invalid
        """
        if not job_id:
            raise ValidationError("Job ID cannot be empty")
        
        if len(job_id) > cls.JOB_ID_MAX_LENGTH:
            raise ValidationError(
                f"Job ID exceeds maximum length of {cls.JOB_ID_MAX_LENGTH} characters"
            )
        
        if not cls.JOB_ID_PATTERN.match(job_id):
            raise ValidationError(
                "Job ID must contain only alphanumeric characters, hyphens, and underscores"
            )
    
    @classmethod
    def validate_command(cls, command: str) -> None:
        """Validate command string.
        
        Args:
            command: Command to validate
            
        Raises:
            ValidationError: If command is invalid
        """
        if not command:
            raise ValidationError("Command cannot be empty")
        
        if not command.strip():
            raise ValidationError("Command cannot be only whitespace")
        
        if len(command) > cls.COMMAND_MAX_LENGTH:
            raise ValidationError(
                f"Command exceeds maximum length of {cls.COMMAND_MAX_LENGTH} characters"
            )
        
        # Check for dangerous patterns
        for pattern in cls.DANGEROUS_PATTERNS:
            if re.search(pattern, command, re.IGNORECASE):
                raise ValidationError(
                    f"Command contains potentially dangerous pattern. "
                    f"If this is intentional, please review carefully."
                )
    
    @classmethod
    def sanitize_command(cls, command: str) -> str:
        """Sanitize command string by removing control characters.
        
        Args:
            command: Command to sanitize
            
        Returns:
            str: Sanitized command
        """
        # Remove null bytes and other control characters except newlines and tabs
        sanitized = ''.join(
            char for char in command 
            if char == '\n' or char == '\t' or (ord(char) >= 32 and ord(char) != 127)
        )
        return sanitized
    
    @classmethod
    def validate_config_parameter(cls, parameter_name: str, value: Any) -> None:
        """Validate configuration parameter name and value.
        
        Args:
            parameter_name: Name of the configuration parameter
            value: Value to validate
            
        Raises:
            ValidationError: If parameter name or value is invalid
        """
        # Validate parameter name
        if parameter_name not in cls.ALLOWED_CONFIG_PARAMS:
            raise ValidationError(
                f"Invalid parameter name '{parameter_name}'. "
                f"Allowed parameters: {', '.join(sorted(cls.ALLOWED_CONFIG_PARAMS))}"
            )
        
        # Validate value is numeric
        try:
            numeric_value = int(value)
        except (ValueError, TypeError):
            raise ValidationError(
                f"Parameter '{parameter_name}' must be a valid integer"
            )
        
        # Validate value is within acceptable range
        min_val, max_val = cls.CONFIG_RANGES[parameter_name]
        if not (min_val <= numeric_value <= max_val):
            raise ValidationError(
                f"Parameter '{parameter_name}' must be between {min_val} and {max_val}"
            )
    
    @classmethod
    def validate_worker_count(cls, count: int) -> None:
        """Validate worker count.
        
        Args:
            count: Number of workers
            
        Raises:
            ValidationError: If count is invalid
        """
        if not isinstance(count, int):
            raise ValidationError("Worker count must be an integer")
        
        if count <= 0:
            raise ValidationError("Worker count must be greater than 0")
        
        if count > 100:
            raise ValidationError(
                "Worker count exceeds maximum of 100. "
                "For larger deployments, consider using auto-scaling."
            )
    
    @classmethod
    def validate_instance_id(cls, instance_id: str) -> None:
        """Validate EC2 instance ID format.
        
        Args:
            instance_id: EC2 instance ID
            
        Raises:
            ValidationError: If instance ID format is invalid
        """
        if not instance_id:
            raise ValidationError("Instance ID cannot be empty")
        
        # EC2 instance IDs follow pattern: i-xxxxxxxxxxxxxxxxx (17 hex chars after i-)
        pattern = re.compile(r'^i-[0-9a-f]{8,17}$')
        if not pattern.match(instance_id):
            raise ValidationError(
                f"Invalid instance ID format: '{instance_id}'. "
                f"Expected format: i-xxxxxxxxxxxxxxxxx"
            )
    
    @classmethod
    def validate_ami_id(cls, ami_id: str) -> None:
        """Validate AMI ID format.
        
        Args:
            ami_id: AMI ID
            
        Raises:
            ValidationError: If AMI ID format is invalid
        """
        if not ami_id:
            raise ValidationError("AMI ID cannot be empty")
        
        # AMI IDs follow pattern: ami-xxxxxxxxxxxxxxxxx (17 hex chars after ami-)
        pattern = re.compile(r'^ami-[0-9a-f]{8,17}$')
        if not pattern.match(ami_id):
            raise ValidationError(
                f"Invalid AMI ID format: '{ami_id}'. "
                f"Expected format: ami-xxxxxxxxxxxxxxxxx"
            )
    
    @classmethod
    def validate_limit(cls, limit: int) -> None:
        """Validate query limit parameter.
        
        Args:
            limit: Query limit
            
        Raises:
            ValidationError: If limit is invalid
        """
        if not isinstance(limit, int):
            raise ValidationError("Limit must be an integer")
        
        if limit <= 0:
            raise ValidationError("Limit must be greater than 0")
        
        if limit > 10000:
            raise ValidationError(
                "Limit exceeds maximum of 10000. "
                "Use pagination for larger result sets."
            )
