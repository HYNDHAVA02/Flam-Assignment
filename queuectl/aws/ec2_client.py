"""EC2 client wrapper for worker management."""

from typing import List, Dict, Optional
import boto3
from botocore.exceptions import ClientError


class EC2Client:
    """Wrapper for AWS EC2 worker management operations."""
    
    def __init__(self, client=None):
        """Initialize EC2 client.
        
        Args:
            client: boto3 EC2 client (optional, will create if not provided)
        """
        self.client = client if client else boto3.client('ec2')
    
    def launch_workers(
        self,
        count: int,
        ami_id: str,
        instance_type: str,
        iam_role_name: str,
        user_data: Optional[str] = None,
        key_name: Optional[str] = None,
        security_group_ids: Optional[List[str]] = None,
        subnet_id: Optional[str] = None
    ) -> List[str]:
        """Launch EC2 worker instances.
        
        Args:
            count: Number of instances to launch
            ami_id: AMI ID to use for instances
            instance_type: EC2 instance type (e.g., 't2.micro')
            iam_role_name: Name of IAM role to attach to instances
            user_data: User data script for instance bootstrap (optional)
            key_name: SSH key pair name (optional)
            security_group_ids: List of security group IDs (optional)
            subnet_id: Subnet ID for VPC placement (optional)
            
        Returns:
            List[str]: List of launched instance IDs
            
        Raises:
            ClientError: If EC2 operation fails
        """
        try:
            params = {
                'ImageId': ami_id,
                'InstanceType': instance_type,
                'MinCount': count,
                'MaxCount': count,
                'IamInstanceProfile': {
                    'Name': iam_role_name
                },
                'TagSpecifications': [
                    {
                        'ResourceType': 'instance',
                        'Tags': [
                            {
                                'Key': 'Name',
                                'Value': 'queuectl-worker'
                            },
                            {
                                'Key': 'ManagedBy',
                                'Value': 'queuectl'
                            }
                        ]
                    }
                ]
            }
            
            if user_data:
                params['UserData'] = user_data
            
            if key_name:
                params['KeyName'] = key_name
            
            if security_group_ids:
                params['SecurityGroupIds'] = security_group_ids
            
            if subnet_id:
                params['SubnetId'] = subnet_id
            
            response = self.client.run_instances(**params)
            
            instance_ids = [instance['InstanceId'] for instance in response['Instances']]
            return instance_ids
        except ClientError as e:
            error_code = e.response['Error']['Code']
            if error_code == 'InvalidAMIID.NotFound':
                raise ValueError(f"AMI not found: {ami_id}") from e
            elif error_code == 'InvalidParameterValue':
                raise ValueError("Invalid parameter value") from e
            elif error_code == 'InsufficientInstanceCapacity':
                raise RuntimeError("Insufficient EC2 capacity") from e
            elif error_code == 'UnauthorizedOperation':
                raise PermissionError("Insufficient permissions to launch instances") from e
            else:
                raise
    
    def list_workers(self, include_terminated: bool = False) -> List[Dict]:
        """List worker instances by tag.
        
        Args:
            include_terminated: If True, include terminated instances
            
        Returns:
            List[Dict]: List of worker instance information dictionaries
            
        Raises:
            ClientError: If EC2 operation fails
        """
        try:
            filters = [
                {
                    'Name': 'tag:Name',
                    'Values': ['queuectl-worker']
                }
            ]
            
            if not include_terminated:
                filters.append({
                    'Name': 'instance-state-name',
                    'Values': ['pending', 'running', 'stopping', 'stopped']
                })
            
            response = self.client.describe_instances(Filters=filters)
            
            workers = []
            for reservation in response['Reservations']:
                for instance in reservation['Instances']:
                    workers.append({
                        'instance_id': instance['InstanceId'],
                        'state': instance['State']['Name'],
                        'instance_type': instance['InstanceType'],
                        'launch_time': instance['LaunchTime'],
                        'private_ip': instance.get('PrivateIpAddress'),
                        'public_ip': instance.get('PublicIpAddress')
                    })
            
            return workers
        except ClientError as e:
            error_code = e.response['Error']['Code']
            if error_code == 'UnauthorizedOperation':
                raise PermissionError("Insufficient permissions to describe instances") from e
            else:
                raise
    
    def terminate_workers(self, instance_ids: Optional[List[str]] = None) -> List[str]:
        """Terminate worker instances.
        
        Args:
            instance_ids: List of specific instance IDs to terminate (optional)
                         If not provided, terminates all queuectl-worker instances
            
        Returns:
            List[str]: List of terminated instance IDs
            
        Raises:
            ClientError: If EC2 operation fails
        """
        try:
            # If no specific instances provided, get all workers
            if instance_ids is None:
                workers = self.list_workers(include_terminated=False)
                instance_ids = [w['instance_id'] for w in workers]
            
            if not instance_ids:
                return []
            
            response = self.client.terminate_instances(
                InstanceIds=instance_ids
            )
            
            terminated_ids = [
                instance['InstanceId']
                for instance in response['TerminatingInstances']
            ]
            
            return terminated_ids
        except ClientError as e:
            error_code = e.response['Error']['Code']
            if error_code == 'InvalidInstanceID.NotFound':
                raise ValueError("One or more instance IDs not found") from e
            elif error_code == 'UnauthorizedOperation':
                raise PermissionError("Insufficient permissions to terminate instances") from e
            else:
                raise
    
    def wait_for_instances_running(
        self,
        instance_ids: List[str],
        max_attempts: int = 40,
        delay: int = 15
    ) -> None:
        """Wait for instances to reach running state.
        
        Args:
            instance_ids: List of instance IDs to wait for
            max_attempts: Maximum number of polling attempts
            delay: Delay between attempts in seconds
            
        Raises:
            RuntimeError: If instances don't reach running state within timeout
            ClientError: If EC2 operation fails
        """
        try:
            waiter = self.client.get_waiter('instance_running')
            waiter.wait(
                InstanceIds=instance_ids,
                WaiterConfig={
                    'Delay': delay,
                    'MaxAttempts': max_attempts
                }
            )
        except Exception as e:
            raise RuntimeError(f"Instances did not reach running state: {e}") from e
    
    def get_instance_status(self, instance_ids: List[str]) -> List[Dict]:
        """Get status of specific instances.
        
        Args:
            instance_ids: List of instance IDs
            
        Returns:
            List[Dict]: List of instance status information
            
        Raises:
            ClientError: If EC2 operation fails
        """
        try:
            response = self.client.describe_instance_status(
                InstanceIds=instance_ids,
                IncludeAllInstances=True
            )
            
            statuses = []
            for status in response['InstanceStatuses']:
                statuses.append({
                    'instance_id': status['InstanceId'],
                    'instance_state': status['InstanceState']['Name'],
                    'system_status': status.get('SystemStatus', {}).get('Status'),
                    'instance_status': status.get('InstanceStatus', {}).get('Status')
                })
            
            return statuses
        except ClientError as e:
            error_code = e.response['Error']['Code']
            if error_code == 'InvalidInstanceID.NotFound':
                raise ValueError("One or more instance IDs not found") from e
            else:
                raise
