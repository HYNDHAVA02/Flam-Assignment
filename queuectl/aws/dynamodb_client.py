"""DynamoDB client wrapper for job store operations."""

from typing import List, Optional, Dict
import boto3
from botocore.exceptions import ClientError
from queuectl.models.job import Job, JobState


class DynamoDBClient:
    """Wrapper for AWS DynamoDB job store operations."""
    
    def __init__(self, table_name: str, client=None):
        """Initialize DynamoDB client.
        
        Args:
            table_name: Name of the DynamoDB table
            client: boto3 DynamoDB client (optional, will create if not provided)
        """
        self.table_name = table_name
        self.client = client if client else boto3.client('dynamodb')
    
    def put_job(self, job: Job, prevent_overwrite: bool = True) -> None:
        """Create a new job record in DynamoDB.
        
        Args:
            job: Job instance to store
            prevent_overwrite: If True, use conditional write to prevent duplicate IDs
            
        Raises:
            ValueError: If job ID already exists (when prevent_overwrite=True)
            ClientError: If DynamoDB operation fails
        """
        try:
            item = self._job_to_item(job)
            
            params = {
                'TableName': self.table_name,
                'Item': item
            }
            
            # Add condition to prevent overwriting existing job
            if prevent_overwrite:
                params['ConditionExpression'] = 'attribute_not_exists(id)'
            
            self.client.put_item(**params)
        except ClientError as e:
            error_code = e.response['Error']['Code']
            if error_code == 'ConditionalCheckFailedException':
                raise ValueError(f"Job with ID '{job.id}' already exists") from e
            elif error_code == 'ResourceNotFoundException':
                raise ValueError(f"Table does not exist: {self.table_name}") from e
            else:
                raise
    
    def get_job(self, job_id: str) -> Optional[Job]:
        """Retrieve a job by ID.
        
        Args:
            job_id: Unique job identifier
            
        Returns:
            Job: Job instance if found, None otherwise
            
        Raises:
            ClientError: If DynamoDB operation fails
        """
        try:
            response = self.client.get_item(
                TableName=self.table_name,
                Key={'id': {'S': job_id}},
                ConsistentRead=True
            )
            
            if 'Item' not in response:
                return None
            
            return self._item_to_job(response['Item'])
        except ClientError as e:
            error_code = e.response['Error']['Code']
            if error_code == 'ResourceNotFoundException':
                raise ValueError(f"Table does not exist: {self.table_name}") from e
            else:
                raise
    
    def update_job_state(
        self,
        job_id: str,
        state: JobState,
        attempts: Optional[int] = None,
        output: Optional[str] = None,
        error: Optional[str] = None,
        expected_state: Optional[JobState] = None
    ) -> bool:
        """Update job state and related fields with atomic state transitions.
        
        Uses conditional expressions to ensure valid state transitions and prevent
        race conditions. For example, prevents transitioning from COMPLETED to PROCESSING.
        
        Args:
            job_id: Unique job identifier
            state: New job state
            attempts: New attempts count (optional)
            output: Job output (optional)
            error: Error message (optional)
            expected_state: Expected current state for conditional update (optional)
            
        Returns:
            bool: True if update succeeded, False if condition failed
            
        Raises:
            ClientError: If DynamoDB operation fails (other than condition check)
        """
        try:
            from datetime import datetime
            
            # Build update expression dynamically
            update_parts = ['#state = :state', '#updated_at = :updated_at']
            expression_attribute_names = {
                '#state': 'state',
                '#updated_at': 'updated_at'
            }
            expression_attribute_values = {
                ':state': {'S': state.value},
                ':updated_at': {'S': datetime.utcnow().isoformat()}
            }
            
            if attempts is not None:
                update_parts.append('#attempts = :attempts')
                expression_attribute_names['#attempts'] = 'attempts'
                expression_attribute_values[':attempts'] = {'N': str(attempts)}
            
            if output is not None:
                update_parts.append('#output = :output')
                expression_attribute_names['#output'] = 'output'
                expression_attribute_values[':output'] = {'S': output}
            
            if error is not None:
                update_parts.append('#error = :error')
                expression_attribute_names['#error'] = 'error'
                expression_attribute_values[':error'] = {'S': error}
            
            update_expression = 'SET ' + ', '.join(update_parts)
            
            # Build condition expression to prevent invalid state transitions
            condition_parts = []
            
            # Always ensure the job exists
            condition_parts.append('attribute_exists(id)')
            
            # If expected_state is provided, enforce it
            if expected_state is not None:
                condition_parts.append('#state = :expected_state')
                expression_attribute_values[':expected_state'] = {'S': expected_state.value}
            else:
                # Define valid state transitions to prevent invalid ones
                # COMPLETED and DEAD are terminal states - cannot transition from them
                if state != JobState.COMPLETED and state != JobState.DEAD:
                    condition_parts.append('#state <> :completed_state')
                    condition_parts.append('#state <> :dead_state')
                    expression_attribute_values[':completed_state'] = {'S': JobState.COMPLETED.value}
                    expression_attribute_values[':dead_state'] = {'S': JobState.DEAD.value}
            
            condition_expression = ' AND '.join(condition_parts) if condition_parts else None
            
            params = {
                'TableName': self.table_name,
                'Key': {'id': {'S': job_id}},
                'UpdateExpression': update_expression,
                'ExpressionAttributeNames': expression_attribute_names,
                'ExpressionAttributeValues': expression_attribute_values
            }
            
            if condition_expression:
                params['ConditionExpression'] = condition_expression
            
            self.client.update_item(**params)
            return True
            
        except ClientError as e:
            error_code = e.response['Error']['Code']
            if error_code == 'ConditionalCheckFailedException':
                # Condition failed - invalid state transition or job doesn't exist
                return False
            elif error_code == 'ResourceNotFoundException':
                raise ValueError(f"Table does not exist: {self.table_name}") from e
            else:
                raise

    def query_jobs_by_state(
        self,
        state: JobState,
        limit: Optional[int] = None
    ) -> List[Job]:
        """Query jobs by state using GSI.
        
        Args:
            state: Job state to filter by
            limit: Maximum number of jobs to return (optional)
            
        Returns:
            List[Job]: List of jobs matching the state
            
        Raises:
            ClientError: If DynamoDB operation fails
        """
        try:
            params = {
                'TableName': self.table_name,
                'IndexName': 'state-updated_at-index',
                'KeyConditionExpression': '#state = :state',
                'ExpressionAttributeNames': {
                    '#state': 'state'
                },
                'ExpressionAttributeValues': {
                    ':state': {'S': state.value}
                },
                'ScanIndexForward': False  # Sort by updated_at descending
            }
            
            if limit is not None:
                params['Limit'] = limit
            
            response = self.client.query(**params)
            
            jobs = []
            for item in response.get('Items', []):
                jobs.append(self._item_to_job(item))
            
            return jobs
        except ClientError as e:
            error_code = e.response['Error']['Code']
            if error_code == 'ResourceNotFoundException':
                raise ValueError(f"Table or index does not exist: {self.table_name}") from e
            else:
                raise
    
    def scan_jobs(self, limit: Optional[int] = None) -> List[Job]:
        """Scan all jobs in the table.
        
        Args:
            limit: Maximum number of jobs to return (optional)
            
        Returns:
            List[Job]: List of all jobs
            
        Raises:
            ClientError: If DynamoDB operation fails
        """
        try:
            params = {
                'TableName': self.table_name,
                'ConsistentRead': False
            }
            
            if limit is not None:
                params['Limit'] = limit
            
            response = self.client.scan(**params)
            
            jobs = []
            for item in response.get('Items', []):
                jobs.append(self._item_to_job(item))
            
            return jobs
        except ClientError as e:
            error_code = e.response['Error']['Code']
            if error_code == 'ResourceNotFoundException':
                raise ValueError(f"Table does not exist: {self.table_name}") from e
            else:
                raise
    
    def count_jobs_by_state(self) -> Dict[str, int]:
        """Count jobs grouped by state.
        
        Returns:
            Dict[str, int]: Dictionary mapping state to count
            
        Raises:
            ClientError: If DynamoDB operation fails
        """
        try:
            counts = {state.value: 0 for state in JobState}
            
            # Scan table and count by state
            params = {
                'TableName': self.table_name,
                'Select': 'SPECIFIC_ATTRIBUTES',
                'ProjectionExpression': '#state',
                'ExpressionAttributeNames': {
                    '#state': 'state'
                }
            }
            
            response = self.client.scan(**params)
            
            for item in response.get('Items', []):
                state = item['state']['S']
                counts[state] = counts.get(state, 0) + 1
            
            # Handle pagination if needed
            while 'LastEvaluatedKey' in response:
                params['ExclusiveStartKey'] = response['LastEvaluatedKey']
                response = self.client.scan(**params)
                
                for item in response.get('Items', []):
                    state = item['state']['S']
                    counts[state] = counts.get(state, 0) + 1
            
            return counts
        except ClientError as e:
            error_code = e.response['Error']['Code']
            if error_code == 'ResourceNotFoundException':
                raise ValueError(f"Table does not exist: {self.table_name}") from e
            else:
                raise
    
    def _job_to_item(self, job: Job) -> Dict:
        """Convert Job to DynamoDB item format.
        
        Args:
            job: Job instance
            
        Returns:
            Dict: DynamoDB item in low-level format
        """
        item = {
            'id': {'S': job.id},
            'command': {'S': job.command},
            'state': {'S': job.state.value},
            'attempts': {'N': str(job.attempts)},
            'max_retries': {'N': str(job.max_retries)},
            'created_at': {'S': job.created_at.isoformat()},
            'updated_at': {'S': job.updated_at.isoformat()}
        }
        
        if job.output:
            item['output'] = {'S': job.output}
        
        if job.error:
            item['error'] = {'S': job.error}
        
        return item
    
    def _item_to_job(self, item: Dict) -> Job:
        """Convert DynamoDB item to Job instance.
        
        Args:
            item: DynamoDB item in low-level format
            
        Returns:
            Job: Job instance
        """
        from datetime import datetime
        
        return Job(
            id=item['id']['S'],
            command=item['command']['S'],
            state=JobState(item['state']['S']),
            attempts=int(item['attempts']['N']),
            max_retries=int(item['max_retries']['N']),
            created_at=datetime.fromisoformat(item['created_at']['S']),
            updated_at=datetime.fromisoformat(item['updated_at']['S']),
            output=item.get('output', {}).get('S'),
            error=item.get('error', {}).get('S')
        )
