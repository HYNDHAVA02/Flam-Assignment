"""Configuration model with SSM integration."""

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Optional
import boto3


@dataclass
class QueueConfig:
    """Configuration model for QueueCTL system."""
    
    max_retries: int
    backoff_base: int
    poll_interval: int
    worker_count: int
    visibility_timeout: int
    max_runtime: int
    
    # Cache management
    _last_refresh: Optional[datetime] = None
    _cache_duration: timedelta = timedelta(minutes=5)
    
    @classmethod
    def load_from_ssm(cls, ssm_client=None) -> 'QueueConfig':
        """Load configuration from SSM Parameter Store.
        
        Args:
            ssm_client: boto3 SSM client (optional, will create if not provided)
            
        Returns:
            QueueConfig: Configuration instance with values from SSM
        """
        if ssm_client is None:
            ssm_client = boto3.client('ssm')
        
        # Define parameter names
        parameter_names = [
            '/queuectl/max_retries',
            '/queuectl/backoff_base',
            '/queuectl/poll_interval',
            '/queuectl/worker_count',
            '/queuectl/visibility_timeout',
            '/queuectl/max_runtime',
        ]
        
        # Fetch parameters in batch
        response = ssm_client.get_parameters(
            Names=parameter_names,
            WithDecryption=False
        )
        
        # Parse parameters into dictionary
        params = {}
        for param in response['Parameters']:
            key = param['Name'].split('/')[-1]  # Extract key from path
            params[key] = int(param['Value'])
        
        # Create config instance
        config = cls(
            max_retries=params['max_retries'],
            backoff_base=params['backoff_base'],
            poll_interval=params['poll_interval'],
            worker_count=params['worker_count'],
            visibility_timeout=params['visibility_timeout'],
            max_runtime=params['max_runtime'],
        )
        
        config._last_refresh = datetime.now()
        return config
    
    def save_to_ssm(self, ssm_client=None):
        """Save configuration to SSM Parameter Store.
        
        Args:
            ssm_client: boto3 SSM client (optional, will create if not provided)
        """
        if ssm_client is None:
            ssm_client = boto3.client('ssm')
        
        # Define parameters to save
        parameters = {
            '/queuectl/max_retries': str(self.max_retries),
            '/queuectl/backoff_base': str(self.backoff_base),
            '/queuectl/poll_interval': str(self.poll_interval),
            '/queuectl/worker_count': str(self.worker_count),
            '/queuectl/visibility_timeout': str(self.visibility_timeout),
            '/queuectl/max_runtime': str(self.max_runtime),
        }
        
        # Save each parameter
        for name, value in parameters.items():
            ssm_client.put_parameter(
                Name=name,
                Value=value,
                Type='String',
                Overwrite=True
            )
    
    def should_refresh(self) -> bool:
        """Check if configuration cache should be refreshed.
        
        Returns:
            bool: True if cache is stale and should be refreshed
        """
        if self._last_refresh is None:
            return True
        
        elapsed = datetime.now() - self._last_refresh
        return elapsed >= self._cache_duration
    
    def refresh_if_needed(self, ssm_client=None) -> 'QueueConfig':
        """Refresh configuration from SSM if cache is stale.
        
        Args:
            ssm_client: boto3 SSM client (optional)
            
        Returns:
            QueueConfig: Updated configuration (self if no refresh needed, new instance if refreshed)
        """
        if self.should_refresh():
            return QueueConfig.load_from_ssm(ssm_client)
        return self
