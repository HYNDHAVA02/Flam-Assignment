"""Unit tests for AWS client wrappers."""

import pytest
from datetime import datetime
from unittest.mock import Mock, MagicMock, patch
from botocore.exceptions import ClientError
from queuectl.aws.sqs_client import SQSClient
from queuectl.aws.dynamodb_client import DynamoDBClient
from queuectl.aws.ec2_client import EC2Client
from queuectl.models.job import Job, JobState


class TestSQSClient:
    """Tests for SQS client wrapper."""
    
    def test_send_message_success(self):
        """Test successful message send."""
        mock_client = Mock()
        mock_client.send_message.return_value = {'MessageId': 'msg-123'}
        
        sqs = SQSClient('https://sqs.us-east-1.amazonaws.com/123/queue', client=mock_client)
        message_id = sqs.send_message({'id': 'job1', 'command': 'echo test'})
        
        assert message_id == 'msg-123'
        mock_client.send_message.assert_called_once()
        call_args = mock_client.send_message.call_args
        assert call_args[1]['QueueUrl'] == 'https://sqs.us-east-1.amazonaws.com/123/queue'
    
    def test_send_message_queue_not_exist(self):
        """Test send_message with non-existent queue."""
        mock_client = Mock()
        mock_client.send_message.side_effect = ClientError(
            {'Error': {'Code': 'QueueDoesNotExist'}}, 'SendMessage'
        )
        
        sqs = SQSClient('https://sqs.us-east-1.amazonaws.com/123/queue', client=mock_client)
        
        with pytest.raises(ValueError, match="Queue does not exist"):
            sqs.send_message({'id': 'job1'})

    def test_send_message_invalid_contents(self):
        """Test send_message with invalid message contents."""
        mock_client = Mock()
        mock_client.send_message.side_effect = ClientError(
            {'Error': {'Code': 'InvalidMessageContents'}}, 'SendMessage'
        )
        
        sqs = SQSClient('https://sqs.us-east-1.amazonaws.com/123/queue', client=mock_client)
        
        with pytest.raises(ValueError, match="Invalid message contents"):
            sqs.send_message({'id': 'job1'})
    
    def test_receive_messages_success(self):
        """Test successful message receive."""
        mock_client = Mock()
        mock_client.receive_message.return_value = {
            'Messages': [
                {'MessageId': 'msg-1', 'Body': '{"id":"job1"}', 'ReceiptHandle': 'handle-1'},
                {'MessageId': 'msg-2', 'Body': '{"id":"job2"}', 'ReceiptHandle': 'handle-2'}
            ]
        }
        
        sqs = SQSClient('https://sqs.us-east-1.amazonaws.com/123/queue', client=mock_client)
        messages = sqs.receive_messages(max_messages=2, wait_time_seconds=10)
        
        assert len(messages) == 2
        assert messages[0]['MessageId'] == 'msg-1'
        mock_client.receive_message.assert_called_once()
        call_args = mock_client.receive_message.call_args
        assert call_args[1]['MaxNumberOfMessages'] == 2
        assert call_args[1]['WaitTimeSeconds'] == 10
    
    def test_receive_messages_empty_queue(self):
        """Test receive_messages with empty queue."""
        mock_client = Mock()
        mock_client.receive_message.return_value = {}
        
        sqs = SQSClient('https://sqs.us-east-1.amazonaws.com/123/queue', client=mock_client)
        messages = sqs.receive_messages()
        
        assert messages == []
    
    def test_receive_messages_with_visibility_timeout(self):
        """Test receive_messages with custom visibility timeout."""
        mock_client = Mock()
        mock_client.receive_message.return_value = {'Messages': []}
        
        sqs = SQSClient('https://sqs.us-east-1.amazonaws.com/123/queue', client=mock_client)
        sqs.receive_messages(visibility_timeout=600)
        
        call_args = mock_client.receive_message.call_args
        assert call_args[1]['VisibilityTimeout'] == 600
    
    def test_delete_message_success(self):
        """Test successful message deletion."""
        mock_client = Mock()
        
        sqs = SQSClient('https://sqs.us-east-1.amazonaws.com/123/queue', client=mock_client)
        sqs.delete_message('receipt-handle-123')
        
        mock_client.delete_message.assert_called_once()
        call_args = mock_client.delete_message.call_args
        assert call_args[1]['ReceiptHandle'] == 'receipt-handle-123'
    
    def test_delete_message_invalid_handle(self):
        """Test delete_message with invalid receipt handle."""
        mock_client = Mock()
        mock_client.delete_message.side_effect = ClientError(
            {'Error': {'Code': 'ReceiptHandleIsInvalid'}}, 'DeleteMessage'
        )
        
        sqs = SQSClient('https://sqs.us-east-1.amazonaws.com/123/queue', client=mock_client)
        
        with pytest.raises(ValueError, match="Invalid receipt handle"):
            sqs.delete_message('invalid-handle')
    
    def test_change_message_visibility_success(self):
        """Test successful visibility timeout change."""
        mock_client = Mock()
        
        sqs = SQSClient('https://sqs.us-east-1.amazonaws.com/123/queue', client=mock_client)
        sqs.change_message_visibility('receipt-handle-123', 300)
        
        mock_client.change_message_visibility.assert_called_once()
        call_args = mock_client.change_message_visibility.call_args
        assert call_args[1]['ReceiptHandle'] == 'receipt-handle-123'
        assert call_args[1]['VisibilityTimeout'] == 300
    
    def test_change_message_visibility_max_timeout(self):
        """Test visibility timeout is capped at AWS maximum."""
        mock_client = Mock()
        
        sqs = SQSClient('https://sqs.us-east-1.amazonaws.com/123/queue', client=mock_client)
        sqs.change_message_visibility('receipt-handle-123', 50000)
        
        call_args = mock_client.change_message_visibility.call_args
        assert call_args[1]['VisibilityTimeout'] == 43200  # AWS max
    
    def test_get_queue_attributes_success(self):
        """Test successful queue attributes retrieval."""
        mock_client = Mock()
        mock_client.get_queue_attributes.return_value = {
            'Attributes': {
                'ApproximateNumberOfMessages': '10',
                'ApproximateNumberOfMessagesNotVisible': '2'
            }
        }
        
        sqs = SQSClient('https://sqs.us-east-1.amazonaws.com/123/queue', client=mock_client)
        attributes = sqs.get_queue_attributes()
        
        assert attributes['ApproximateNumberOfMessages'] == '10'
        assert attributes['ApproximateNumberOfMessagesNotVisible'] == '2'


class TestDynamoDBClient:
    """Tests for DynamoDB client wrapper."""
    
    def create_job(self, **kwargs):
        """Helper to create a test job."""
        defaults = {
            'id': 'test-job-1',
            'command': 'echo test',
            'state': JobState.PENDING,
            'attempts': 0,
            'max_retries': 3,
            'created_at': datetime(2025, 11, 9, 10, 30, 0),
            'updated_at': datetime(2025, 11, 9, 10, 30, 0)
        }
        defaults.update(kwargs)
        return Job(**defaults)

    def test_put_job_success(self):
        """Test successful job creation."""
        mock_client = Mock()
        
        db = DynamoDBClient('queuectl-jobs', client=mock_client)
        job = self.create_job()
        db.put_job(job)
        
        mock_client.put_item.assert_called_once()
        call_args = mock_client.put_item.call_args
        assert call_args[1]['TableName'] == 'queuectl-jobs'
        assert 'ConditionExpression' in call_args[1]
    
    def test_put_job_duplicate_id(self):
        """Test put_job with duplicate ID."""
        mock_client = Mock()
        mock_client.put_item.side_effect = ClientError(
            {'Error': {'Code': 'ConditionalCheckFailedException'}}, 'PutItem'
        )
        
        db = DynamoDBClient('queuectl-jobs', client=mock_client)
        job = self.create_job()
        
        with pytest.raises(ValueError, match="already exists"):
            db.put_job(job)
    
    def test_put_job_without_overwrite_prevention(self):
        """Test put_job without duplicate prevention."""
        mock_client = Mock()
        
        db = DynamoDBClient('queuectl-jobs', client=mock_client)
        job = self.create_job()
        db.put_job(job, prevent_overwrite=False)
        
        call_args = mock_client.put_item.call_args
        assert 'ConditionExpression' not in call_args[1]
    
    def test_get_job_success(self):
        """Test successful job retrieval."""
        mock_client = Mock()
        mock_client.get_item.return_value = {
            'Item': {
                'id': {'S': 'test-job-1'},
                'command': {'S': 'echo test'},
                'state': {'S': 'pending'},
                'attempts': {'N': '0'},
                'max_retries': {'N': '3'},
                'created_at': {'S': '2025-11-09T10:30:00'},
                'updated_at': {'S': '2025-11-09T10:30:00'}
            }
        }
        
        db = DynamoDBClient('queuectl-jobs', client=mock_client)
        job = db.get_job('test-job-1')
        
        assert job is not None
        assert job.id == 'test-job-1'
        assert job.command == 'echo test'
        assert job.state == JobState.PENDING
        mock_client.get_item.assert_called_once()
    
    def test_get_job_not_found(self):
        """Test get_job with non-existent job."""
        mock_client = Mock()
        mock_client.get_item.return_value = {}
        
        db = DynamoDBClient('queuectl-jobs', client=mock_client)
        job = db.get_job('non-existent')
        
        assert job is None
    
    def test_update_job_state_success(self):
        """Test successful job state update."""
        mock_client = Mock()
        
        db = DynamoDBClient('queuectl-jobs', client=mock_client)
        result = db.update_job_state('test-job-1', JobState.PROCESSING, attempts=1)
        
        assert result is True
        mock_client.update_item.assert_called_once()
        call_args = mock_client.update_item.call_args
        assert call_args[1]['Key'] == {'id': {'S': 'test-job-1'}}
    
    def test_update_job_state_with_output_and_error(self):
        """Test job state update with output and error."""
        mock_client = Mock()
        
        db = DynamoDBClient('queuectl-jobs', client=mock_client)
        db.update_job_state(
            'test-job-1',
            JobState.FAILED,
            attempts=2,
            output='command output',
            error='command failed'
        )
        
        call_args = mock_client.update_item.call_args
        assert ':output' in call_args[1]['ExpressionAttributeValues']
        assert ':error' in call_args[1]['ExpressionAttributeValues']
    
    def test_update_job_state_condition_failed(self):
        """Test update_job_state with failed condition."""
        mock_client = Mock()
        mock_client.update_item.side_effect = ClientError(
            {'Error': {'Code': 'ConditionalCheckFailedException'}}, 'UpdateItem'
        )
        
        db = DynamoDBClient('queuectl-jobs', client=mock_client)
        result = db.update_job_state('test-job-1', JobState.PROCESSING)
        
        assert result is False
    
    def test_query_jobs_by_state_success(self):
        """Test successful query by state."""
        mock_client = Mock()
        mock_client.query.return_value = {
            'Items': [
                {
                    'id': {'S': 'job-1'},
                    'command': {'S': 'echo 1'},
                    'state': {'S': 'pending'},
                    'attempts': {'N': '0'},
                    'max_retries': {'N': '3'},
                    'created_at': {'S': '2025-11-09T10:30:00'},
                    'updated_at': {'S': '2025-11-09T10:30:00'}
                },
                {
                    'id': {'S': 'job-2'},
                    'command': {'S': 'echo 2'},
                    'state': {'S': 'pending'},
                    'attempts': {'N': '0'},
                    'max_retries': {'N': '3'},
                    'created_at': {'S': '2025-11-09T10:31:00'},
                    'updated_at': {'S': '2025-11-09T10:31:00'}
                }
            ]
        }
        
        db = DynamoDBClient('queuectl-jobs', client=mock_client)
        jobs = db.query_jobs_by_state(JobState.PENDING)
        
        assert len(jobs) == 2
        assert jobs[0].id == 'job-1'
        assert jobs[1].id == 'job-2'
        mock_client.query.assert_called_once()
        call_args = mock_client.query.call_args
        assert call_args[1]['IndexName'] == 'state-updated_at-index'

    def test_query_jobs_by_state_with_limit(self):
        """Test query by state with limit."""
        mock_client = Mock()
        mock_client.query.return_value = {'Items': []}
        
        db = DynamoDBClient('queuectl-jobs', client=mock_client)
        db.query_jobs_by_state(JobState.PENDING, limit=10)
        
        call_args = mock_client.query.call_args
        assert call_args[1]['Limit'] == 10
    
    def test_scan_jobs_success(self):
        """Test successful job scan."""
        mock_client = Mock()
        mock_client.scan.return_value = {
            'Items': [
                {
                    'id': {'S': 'job-1'},
                    'command': {'S': 'echo 1'},
                    'state': {'S': 'completed'},
                    'attempts': {'N': '1'},
                    'max_retries': {'N': '3'},
                    'created_at': {'S': '2025-11-09T10:30:00'},
                    'updated_at': {'S': '2025-11-09T10:35:00'}
                }
            ]
        }
        
        db = DynamoDBClient('queuectl-jobs', client=mock_client)
        jobs = db.scan_jobs()
        
        assert len(jobs) == 1
        assert jobs[0].id == 'job-1'
        mock_client.scan.assert_called_once()
    
    def test_count_jobs_by_state_success(self):
        """Test successful job count by state."""
        mock_client = Mock()
        mock_client.scan.return_value = {
            'Items': [
                {'state': {'S': 'pending'}},
                {'state': {'S': 'pending'}},
                {'state': {'S': 'processing'}},
                {'state': {'S': 'completed'}},
                {'state': {'S': 'completed'}},
                {'state': {'S': 'completed'}}
            ]
        }
        
        db = DynamoDBClient('queuectl-jobs', client=mock_client)
        counts = db.count_jobs_by_state()
        
        assert counts['pending'] == 2
        assert counts['processing'] == 1
        assert counts['completed'] == 3
        assert counts['failed'] == 0
        assert counts['dead'] == 0


class TestEC2Client:
    """Tests for EC2 client wrapper."""
    
    def test_launch_workers_success(self):
        """Test successful worker launch."""
        mock_client = Mock()
        mock_client.run_instances.return_value = {
            'Instances': [
                {'InstanceId': 'i-123'},
                {'InstanceId': 'i-456'}
            ]
        }
        
        ec2 = EC2Client(client=mock_client)
        instance_ids = ec2.launch_workers(
            count=2,
            ami_id='ami-12345',
            instance_type='t2.micro',
            iam_role_name='queuectl-worker-role'
        )
        
        assert instance_ids == ['i-123', 'i-456']
        mock_client.run_instances.assert_called_once()
        call_args = mock_client.run_instances.call_args
        assert call_args[1]['ImageId'] == 'ami-12345'
        assert call_args[1]['InstanceType'] == 't2.micro'
        assert call_args[1]['MinCount'] == 2
        assert call_args[1]['MaxCount'] == 2
    
    def test_launch_workers_with_user_data(self):
        """Test worker launch with user data."""
        mock_client = Mock()
        mock_client.run_instances.return_value = {'Instances': [{'InstanceId': 'i-123'}]}
        
        ec2 = EC2Client(client=mock_client)
        ec2.launch_workers(
            count=1,
            ami_id='ami-12345',
            instance_type='t2.micro',
            iam_role_name='queuectl-worker-role',
            user_data='#!/bin/bash\necho hello'
        )
        
        call_args = mock_client.run_instances.call_args
        assert call_args[1]['UserData'] == '#!/bin/bash\necho hello'
    
    def test_launch_workers_invalid_ami(self):
        """Test launch_workers with invalid AMI."""
        mock_client = Mock()
        mock_client.run_instances.side_effect = ClientError(
            {'Error': {'Code': 'InvalidAMIID.NotFound'}}, 'RunInstances'
        )
        
        ec2 = EC2Client(client=mock_client)
        
        with pytest.raises(ValueError, match="AMI not found"):
            ec2.launch_workers(
                count=1,
                ami_id='ami-invalid',
                instance_type='t2.micro',
                iam_role_name='queuectl-worker-role'
            )
    
    def test_launch_workers_insufficient_capacity(self):
        """Test launch_workers with insufficient capacity."""
        mock_client = Mock()
        mock_client.run_instances.side_effect = ClientError(
            {'Error': {'Code': 'InsufficientInstanceCapacity'}}, 'RunInstances'
        )
        
        ec2 = EC2Client(client=mock_client)
        
        with pytest.raises(RuntimeError, match="Insufficient EC2 capacity"):
            ec2.launch_workers(
                count=100,
                ami_id='ami-12345',
                instance_type='t2.micro',
                iam_role_name='queuectl-worker-role'
            )

    def test_list_workers_success(self):
        """Test successful worker listing."""
        mock_client = Mock()
        mock_client.describe_instances.return_value = {
            'Reservations': [
                {
                    'Instances': [
                        {
                            'InstanceId': 'i-123',
                            'State': {'Name': 'running'},
                            'InstanceType': 't2.micro',
                            'LaunchTime': datetime(2025, 11, 9, 10, 0, 0),
                            'PrivateIpAddress': '10.0.1.5',
                            'PublicIpAddress': '54.1.2.3'
                        },
                        {
                            'InstanceId': 'i-456',
                            'State': {'Name': 'running'},
                            'InstanceType': 't2.micro',
                            'LaunchTime': datetime(2025, 11, 9, 10, 5, 0),
                            'PrivateIpAddress': '10.0.1.6'
                        }
                    ]
                }
            ]
        }
        
        ec2 = EC2Client(client=mock_client)
        workers = ec2.list_workers()
        
        assert len(workers) == 2
        assert workers[0]['instance_id'] == 'i-123'
        assert workers[0]['state'] == 'running'
        assert workers[0]['public_ip'] == '54.1.2.3'
        assert workers[1]['instance_id'] == 'i-456'
        assert workers[1]['public_ip'] is None
    
    def test_list_workers_filters_terminated(self):
        """Test list_workers filters out terminated instances by default."""
        mock_client = Mock()
        mock_client.describe_instances.return_value = {'Reservations': []}
        
        ec2 = EC2Client(client=mock_client)
        ec2.list_workers(include_terminated=False)
        
        call_args = mock_client.describe_instances.call_args
        filters = call_args[1]['Filters']
        state_filter = next(f for f in filters if f['Name'] == 'instance-state-name')
        assert 'terminated' not in state_filter['Values']
    
    def test_list_workers_includes_terminated(self):
        """Test list_workers can include terminated instances."""
        mock_client = Mock()
        mock_client.describe_instances.return_value = {'Reservations': []}
        
        ec2 = EC2Client(client=mock_client)
        ec2.list_workers(include_terminated=True)
        
        call_args = mock_client.describe_instances.call_args
        filters = call_args[1]['Filters']
        # Should only have tag filter, not state filter
        assert len([f for f in filters if f['Name'] == 'instance-state-name']) == 0
    
    def test_terminate_workers_with_instance_ids(self):
        """Test terminating specific workers."""
        mock_client = Mock()
        mock_client.terminate_instances.return_value = {
            'TerminatingInstances': [
                {'InstanceId': 'i-123'},
                {'InstanceId': 'i-456'}
            ]
        }
        
        ec2 = EC2Client(client=mock_client)
        terminated = ec2.terminate_workers(instance_ids=['i-123', 'i-456'])
        
        assert terminated == ['i-123', 'i-456']
        mock_client.terminate_instances.assert_called_once()
        call_args = mock_client.terminate_instances.call_args
        assert call_args[1]['InstanceIds'] == ['i-123', 'i-456']
    
    def test_terminate_workers_all(self):
        """Test terminating all workers."""
        mock_client = Mock()
        mock_client.describe_instances.return_value = {
            'Reservations': [
                {
                    'Instances': [
                        {
                            'InstanceId': 'i-123',
                            'State': {'Name': 'running'},
                            'InstanceType': 't2.micro',
                            'LaunchTime': datetime(2025, 11, 9, 10, 0, 0)
                        }
                    ]
                }
            ]
        }
        mock_client.terminate_instances.return_value = {
            'TerminatingInstances': [{'InstanceId': 'i-123'}]
        }
        
        ec2 = EC2Client(client=mock_client)
        terminated = ec2.terminate_workers()
        
        assert terminated == ['i-123']
        mock_client.terminate_instances.assert_called_once()
    
    def test_terminate_workers_empty_list(self):
        """Test terminating workers with empty list."""
        mock_client = Mock()
        
        ec2 = EC2Client(client=mock_client)
        terminated = ec2.terminate_workers(instance_ids=[])
        
        assert terminated == []
        mock_client.terminate_instances.assert_not_called()
    
    def test_terminate_workers_invalid_instance_id(self):
        """Test terminate_workers with invalid instance ID."""
        mock_client = Mock()
        mock_client.terminate_instances.side_effect = ClientError(
            {'Error': {'Code': 'InvalidInstanceID.NotFound'}}, 'TerminateInstances'
        )
        
        ec2 = EC2Client(client=mock_client)
        
        with pytest.raises(ValueError, match="instance IDs not found"):
            ec2.terminate_workers(instance_ids=['i-invalid'])
    
    def test_get_instance_status_success(self):
        """Test successful instance status retrieval."""
        mock_client = Mock()
        mock_client.describe_instance_status.return_value = {
            'InstanceStatuses': [
                {
                    'InstanceId': 'i-123',
                    'InstanceState': {'Name': 'running'},
                    'SystemStatus': {'Status': 'ok'},
                    'InstanceStatus': {'Status': 'ok'}
                }
            ]
        }
        
        ec2 = EC2Client(client=mock_client)
        statuses = ec2.get_instance_status(['i-123'])
        
        assert len(statuses) == 1
        assert statuses[0]['instance_id'] == 'i-123'
        assert statuses[0]['instance_state'] == 'running'
        assert statuses[0]['system_status'] == 'ok'
