"""Job data model with serialization methods."""

from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import Optional
import json


class JobState(Enum):
    """Job state enumeration."""
    PENDING = "pending"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"
    DEAD = "dead"


@dataclass
class Job:
    """Job data model representing a unit of work."""
    
    id: str
    command: str
    state: JobState
    attempts: int
    max_retries: int
    created_at: datetime
    updated_at: datetime
    output: Optional[str] = None
    error: Optional[str] = None
    
    def to_dynamodb_item(self) -> dict:
        """Convert Job to DynamoDB item format.
        
        Returns:
            dict: DynamoDB item representation
        """
        return {
            'id': self.id,
            'command': self.command,
            'state': self.state.value,
            'attempts': self.attempts,
            'max_retries': self.max_retries,
            'created_at': self.created_at.isoformat(),
            'updated_at': self.updated_at.isoformat(),
            'output': self.output if self.output else '',
            'error': self.error if self.error else '',
        }
    
    @classmethod
    def from_dynamodb_item(cls, item: dict) -> 'Job':
        """Create Job from DynamoDB item.
        
        Args:
            item: DynamoDB item dictionary
            
        Returns:
            Job: Job instance
        """
        return cls(
            id=item['id'],
            command=item['command'],
            state=JobState(item['state']),
            attempts=int(item['attempts']),
            max_retries=int(item['max_retries']),
            created_at=datetime.fromisoformat(item['created_at']),
            updated_at=datetime.fromisoformat(item['updated_at']),
            output=item.get('output') if item.get('output') else None,
            error=item.get('error') if item.get('error') else None,
        )
    
    def to_sqs_message(self) -> dict:
        """Convert Job to SQS message body format.
        
        Returns:
            dict: SQS message body
        """
        return {
            'id': self.id,
            'command': self.command,
            'created_at': self.created_at.isoformat(),
        }
    
    @classmethod
    def from_sqs_message(cls, message: dict) -> 'Job':
        """Create Job from SQS message.
        
        Args:
            message: SQS message body dictionary
            
        Returns:
            Job: Job instance with minimal fields populated
        """
        # Parse message body if it's a string
        if isinstance(message, str):
            message = json.loads(message)
        
        created_at = datetime.fromisoformat(message['created_at'])
        
        return cls(
            id=message['id'],
            command=message['command'],
            state=JobState.PENDING,
            attempts=0,
            max_retries=3,  # Default, should be loaded from config
            created_at=created_at,
            updated_at=created_at,
        )
