"""SSM Parameter Store client wrapper."""

from typing import Optional
import boto3
from botocore.exceptions import ClientError


class SSMClient:
    """Wrapper for AWS SSM Parameter Store operations."""
    
    # Allowed parameter keys for validation
    ALLOWED_PARAMETERS = {
        'max_retries',
        'backoff_base',
        'poll_interval',
        'worker_count',
        'visibility_timeout',
        'max_runtime',
    }
    
    def __init__(self, client=None):
        """Initialize SSM client.
        
        Args:
            client: boto3 SSM client (optional, will create if not provided)
        """
        self.client = client if client else boto3.client('ssm')
    
    def get_parameter(self, parameter_name: str) -> str:
        """Get a parameter value from Parameter Store.
        
        Args:
            parameter_name: Name of the parameter (without /queuectl/ prefix)
            
        Returns:
            str: Parameter value
            
        Raises:
            ValueError: If parameter does not exist or is invalid
            ClientError: If SSM operation fails
        """
        # Validate parameter name
        if parameter_name not in self.ALLOWED_PARAMETERS:
            raise ValueError(
                f"Invalid parameter name: {parameter_name}. "
                f"Allowed parameters: {', '.join(sorted(self.ALLOWED_PARAMETERS))}"
            )
        
        # Construct full parameter path
        parameter_path = f'/queuectl/{parameter_name}'
        
        try:
            response = self.client.get_parameter(
                Name=parameter_path,
                WithDecryption=False
            )
            return response['Parameter']['Value']
        except ClientError as e:
            error_code = e.response['Error']['Code']
            if error_code == 'ParameterNotFound':
                raise ValueError(f"Parameter not found: {parameter_name}") from e
            else:
                raise
    
    def put_parameter(self, parameter_name: str, value: str) -> None:
        """Set a parameter value in Parameter Store.
        
        Args:
            parameter_name: Name of the parameter (without /queuectl/ prefix)
            value: Value to set (will be stored as string)
            
        Raises:
            ValueError: If parameter name is invalid
            ClientError: If SSM operation fails
        """
        # Validate parameter name
        if parameter_name not in self.ALLOWED_PARAMETERS:
            raise ValueError(
                f"Invalid parameter name: {parameter_name}. "
                f"Allowed parameters: {', '.join(sorted(self.ALLOWED_PARAMETERS))}"
            )
        
        # Construct full parameter path
        parameter_path = f'/queuectl/{parameter_name}'
        
        try:
            self.client.put_parameter(
                Name=parameter_path,
                Value=str(value),
                Type='String',
                Overwrite=True
            )
        except ClientError as e:
            error_code = e.response['Error']['Code']
            if error_code == 'ParameterLimitExceeded':
                raise ValueError("Parameter limit exceeded") from e
            else:
                raise
