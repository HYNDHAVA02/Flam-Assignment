"""SQS client wrapper for queue operations."""

import json
from typing import List, Dict, Optional
import boto3
from botocore.exceptions import ClientError


class SQSClient:
    """Wrapper for AWS SQS operations."""
    
    def __init__(self, queue_url: str, client=None):
        """Initialize SQS client.
        
        Args:
            queue_url: URL of the SQS queue
            client: boto3 SQS client (optional, will create if not provided)
        """
        self.queue_url = queue_url
        self.client = client if client else boto3.client('sqs')
    
    def send_message(self, message_body: dict) -> str:
        """Send a message to the queue.
        
        Args:
            message_body: Dictionary to send as message body
            
        Returns:
            str: Message ID of the sent message
            
        Raises:
            ClientError: If SQS operation fails
        """
        try:
            response = self.client.send_message(
                QueueUrl=self.queue_url,
                MessageBody=json.dumps(message_body)
            )
            return response['MessageId']
        except ClientError as e:
            error_code = e.response['Error']['Code']
            if error_code == 'QueueDoesNotExist':
                raise ValueError(f"Queue does not exist: {self.queue_url}") from e
            elif error_code == 'InvalidMessageContents':
                raise ValueError("Invalid message contents") from e
            else:
                raise
    
    def receive_messages(
        self,
        max_messages: int = 1,
        wait_time_seconds: int = 20,
        visibility_timeout: Optional[int] = None
    ) -> List[Dict]:
        """Receive messages from the queue with long polling.
        
        Args:
            max_messages: Maximum number of messages to receive (1-10)
            wait_time_seconds: Long polling wait time in seconds (0-20)
            visibility_timeout: Visibility timeout in seconds (optional)
            
        Returns:
            List[Dict]: List of message dictionaries with 'Body', 'ReceiptHandle', etc.
            
        Raises:
            ClientError: If SQS operation fails
        """
        try:
            params = {
                'QueueUrl': self.queue_url,
                'MaxNumberOfMessages': min(max_messages, 10),  # AWS limit is 10
                'WaitTimeSeconds': min(wait_time_seconds, 20),  # AWS limit is 20
                'AttributeNames': ['All'],
                'MessageAttributeNames': ['All']
            }
            
            if visibility_timeout is not None:
                params['VisibilityTimeout'] = visibility_timeout
            
            response = self.client.receive_message(**params)
            return response.get('Messages', [])
        except ClientError as e:
            error_code = e.response['Error']['Code']
            if error_code == 'QueueDoesNotExist':
                raise ValueError(f"Queue does not exist: {self.queue_url}") from e
            else:
                raise
    
    def delete_message(self, receipt_handle: str) -> None:
        """Delete a message from the queue.
        
        Args:
            receipt_handle: Receipt handle of the message to delete
            
        Raises:
            ClientError: If SQS operation fails
        """
        try:
            self.client.delete_message(
                QueueUrl=self.queue_url,
                ReceiptHandle=receipt_handle
            )
        except ClientError as e:
            error_code = e.response['Error']['Code']
            if error_code == 'ReceiptHandleIsInvalid':
                raise ValueError("Invalid receipt handle") from e
            elif error_code == 'QueueDoesNotExist':
                raise ValueError(f"Queue does not exist: {self.queue_url}") from e
            else:
                raise
    
    def change_message_visibility(
        self,
        receipt_handle: str,
        visibility_timeout: int
    ) -> None:
        """Change the visibility timeout of a message.
        
        Used for implementing retry delays with exponential backoff.
        
        Args:
            receipt_handle: Receipt handle of the message
            visibility_timeout: New visibility timeout in seconds (0-43200)
            
        Raises:
            ClientError: If SQS operation fails
        """
        try:
            self.client.change_message_visibility(
                QueueUrl=self.queue_url,
                ReceiptHandle=receipt_handle,
                VisibilityTimeout=min(visibility_timeout, 43200)  # AWS max is 12 hours
            )
        except ClientError as e:
            error_code = e.response['Error']['Code']
            if error_code == 'ReceiptHandleIsInvalid':
                raise ValueError("Invalid receipt handle") from e
            elif error_code == 'MessageNotInflight':
                raise ValueError("Message is not in flight") from e
            elif error_code == 'QueueDoesNotExist':
                raise ValueError(f"Queue does not exist: {self.queue_url}") from e
            else:
                raise
    
    def get_queue_attributes(self, attribute_names: List[str] = None) -> Dict:
        """Get queue attributes.
        
        Args:
            attribute_names: List of attribute names to retrieve (optional, defaults to All)
            
        Returns:
            Dict: Queue attributes
            
        Raises:
            ClientError: If SQS operation fails
        """
        try:
            if attribute_names is None:
                attribute_names = ['All']
            
            response = self.client.get_queue_attributes(
                QueueUrl=self.queue_url,
                AttributeNames=attribute_names
            )
            return response.get('Attributes', {})
        except ClientError as e:
            error_code = e.response['Error']['Code']
            if error_code == 'QueueDoesNotExist':
                raise ValueError(f"Queue does not exist: {self.queue_url}") from e
            else:
                raise
