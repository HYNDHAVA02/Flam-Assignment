"""CloudWatch Logs client wrapper for job output logging."""

from typing import List, Dict, Optional
from datetime import datetime
import boto3
from botocore.exceptions import ClientError


class CloudWatchLogsClient:
    """Wrapper for AWS CloudWatch Logs operations."""
    
    def __init__(self, log_group_name: str, client=None):
        """Initialize CloudWatch Logs client.
        
        Args:
            log_group_name: Name of the CloudWatch log group
            client: boto3 CloudWatch Logs client (optional, will create if not provided)
        """
        self.log_group_name = log_group_name
        self.client = client if client else boto3.client('logs')
        self._ensure_log_group_exists()
    
    def _ensure_log_group_exists(self) -> None:
        """Create log group if it doesn't exist.
        
        Raises:
            ClientError: If CloudWatch Logs operation fails
        """
        try:
            self.client.create_log_group(logGroupName=self.log_group_name)
        except ClientError as e:
            error_code = e.response['Error']['Code']
            if error_code == 'ResourceAlreadyExistsException':
                # Log group already exists, which is fine
                pass
            else:
                raise
    
    def create_log_stream(self, log_stream_name: str) -> None:
        """Create a log stream for a job execution.
        
        Args:
            log_stream_name: Name of the log stream (typically job ID)
            
        Raises:
            ClientError: If CloudWatch Logs operation fails
        """
        try:
            self.client.create_log_stream(
                logGroupName=self.log_group_name,
                logStreamName=log_stream_name
            )
        except ClientError as e:
            error_code = e.response['Error']['Code']
            if error_code == 'ResourceAlreadyExistsException':
                # Log stream already exists, which is acceptable
                pass
            elif error_code == 'ResourceNotFoundException':
                # Log group doesn't exist, create it and retry
                self._ensure_log_group_exists()
                self.client.create_log_stream(
                    logGroupName=self.log_group_name,
                    logStreamName=log_stream_name
                )
            else:
                raise
    
    def put_log_events(
        self,
        log_stream_name: str,
        messages: List[str],
        sequence_token: Optional[str] = None
    ) -> str:
        """Send log events to a log stream.
        
        Args:
            log_stream_name: Name of the log stream
            messages: List of log messages to send
            sequence_token: Sequence token for ordering (optional)
            
        Returns:
            str: Next sequence token for subsequent calls
            
        Raises:
            ClientError: If CloudWatch Logs operation fails
        """
        try:
            # Convert messages to log events with timestamps
            log_events = []
            timestamp = int(datetime.utcnow().timestamp() * 1000)  # Milliseconds
            
            for i, message in enumerate(messages):
                log_events.append({
                    'timestamp': timestamp + i,  # Increment to maintain order
                    'message': message
                })
            
            params = {
                'logGroupName': self.log_group_name,
                'logStreamName': log_stream_name,
                'logEvents': log_events
            }
            
            if sequence_token:
                params['sequenceToken'] = sequence_token
            
            response = self.client.put_log_events(**params)
            return response.get('nextSequenceToken')
        except ClientError as e:
            error_code = e.response['Error']['Code']
            if error_code == 'ResourceNotFoundException':
                # Log stream doesn't exist, create it and retry
                self.create_log_stream(log_stream_name)
                return self.put_log_events(log_stream_name, messages, None)
            elif error_code == 'InvalidSequenceTokenException':
                # Get the expected sequence token from error message and retry
                expected_token = e.response['Error']['Message'].split('is: ')[-1]
                if expected_token == 'null':
                    expected_token = None
                return self.put_log_events(log_stream_name, messages, expected_token)
            elif error_code == 'DataAlreadyAcceptedException':
                # Events already accepted, return the next token
                return e.response.get('expectedSequenceToken')
            else:
                raise
    
    def put_log_event(
        self,
        log_stream_name: str,
        message: str,
        sequence_token: Optional[str] = None
    ) -> str:
        """Send a single log event to a log stream.
        
        Args:
            log_stream_name: Name of the log stream
            message: Log message to send
            sequence_token: Sequence token for ordering (optional)
            
        Returns:
            str: Next sequence token for subsequent calls
            
        Raises:
            ClientError: If CloudWatch Logs operation fails
        """
        return self.put_log_events(log_stream_name, [message], sequence_token)
    
    def get_log_events(
        self,
        log_stream_name: str,
        start_time: Optional[int] = None,
        end_time: Optional[int] = None,
        limit: int = 100
    ) -> List[Dict]:
        """Retrieve log events from a log stream.
        
        Args:
            log_stream_name: Name of the log stream
            start_time: Start time in milliseconds since epoch (optional)
            end_time: End time in milliseconds since epoch (optional)
            limit: Maximum number of events to retrieve
            
        Returns:
            List[Dict]: List of log event dictionaries
            
        Raises:
            ClientError: If CloudWatch Logs operation fails
        """
        try:
            params = {
                'logGroupName': self.log_group_name,
                'logStreamName': log_stream_name,
                'limit': limit,
                'startFromHead': True
            }
            
            if start_time:
                params['startTime'] = start_time
            
            if end_time:
                params['endTime'] = end_time
            
            response = self.client.get_log_events(**params)
            return response.get('events', [])
        except ClientError as e:
            error_code = e.response['Error']['Code']
            if error_code == 'ResourceNotFoundException':
                raise ValueError(f"Log stream not found: {log_stream_name}") from e
            else:
                raise
    
    def delete_log_stream(self, log_stream_name: str) -> None:
        """Delete a log stream.
        
        Args:
            log_stream_name: Name of the log stream to delete
            
        Raises:
            ClientError: If CloudWatch Logs operation fails
        """
        try:
            self.client.delete_log_stream(
                logGroupName=self.log_group_name,
                logStreamName=log_stream_name
            )
        except ClientError as e:
            error_code = e.response['Error']['Code']
            if error_code == 'ResourceNotFoundException':
                # Log stream doesn't exist, which is fine
                pass
            else:
                raise
    
    def list_log_streams(
        self,
        prefix: Optional[str] = None,
        limit: int = 50
    ) -> List[Dict]:
        """List log streams in the log group.
        
        Args:
            prefix: Filter log streams by name prefix (optional)
            limit: Maximum number of streams to return
            
        Returns:
            List[Dict]: List of log stream information dictionaries
            
        Raises:
            ClientError: If CloudWatch Logs operation fails
        """
        try:
            params = {
                'logGroupName': self.log_group_name,
                'limit': limit,
                'orderBy': 'LastEventTime',
                'descending': True
            }
            
            if prefix:
                params['logStreamNamePrefix'] = prefix
            
            response = self.client.describe_log_streams(**params)
            
            streams = []
            for stream in response.get('logStreams', []):
                streams.append({
                    'name': stream['logStreamName'],
                    'creation_time': stream.get('creationTime'),
                    'last_event_time': stream.get('lastEventTime'),
                    'last_ingestion_time': stream.get('lastIngestionTime')
                })
            
            return streams
        except ClientError as e:
            error_code = e.response['Error']['Code']
            if error_code == 'ResourceNotFoundException':
                raise ValueError(f"Log group not found: {self.log_group_name}") from e
            else:
                raise
