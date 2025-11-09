"""CloudWatch Metrics client wrapper for custom metrics emission."""

from typing import List, Dict, Optional
from datetime import datetime
import boto3
from botocore.exceptions import ClientError


class CloudWatchMetricsClient:
    """Wrapper for AWS CloudWatch Metrics operations."""
    
    NAMESPACE = 'QueueCTL'
    
    def __init__(self, client=None):
        """Initialize CloudWatch Metrics client.
        
        Args:
            client: boto3 CloudWatch client (optional, will create if not provided)
        """
        self.client = client if client else boto3.client('cloudwatch')
    
    def emit_job_enqueued(self, job_id: str, state: str = 'pending') -> None:
        """Emit JobsEnqueued metric when a job is added.
        
        Args:
            job_id: Job identifier
            state: Job state (default: pending)
            
        Raises:
            ClientError: If CloudWatch operation fails
        """
        self._put_metric(
            metric_name='JobsEnqueued',
            value=1,
            unit='Count',
            dimensions=[
                {'Name': 'State', 'Value': state}
            ]
        )
    
    def emit_job_completed(self, job_id: str, worker_id: str) -> None:
        """Emit JobsCompleted metric on successful execution.
        
        Args:
            job_id: Job identifier
            worker_id: Worker instance identifier
            
        Raises:
            ClientError: If CloudWatch operation fails
        """
        self._put_metric(
            metric_name='JobsCompleted',
            value=1,
            unit='Count',
            dimensions=[
                {'Name': 'State', 'Value': 'completed'},
                {'Name': 'WorkerId', 'Value': worker_id}
            ]
        )
    
    def emit_job_failed(self, job_id: str, worker_id: str, state: str = 'failed') -> None:
        """Emit JobsFailed metric on job failure.
        
        Args:
            job_id: Job identifier
            worker_id: Worker instance identifier
            state: Job state (failed or dead)
            
        Raises:
            ClientError: If CloudWatch operation fails
        """
        self._put_metric(
            metric_name='JobsFailed',
            value=1,
            unit='Count',
            dimensions=[
                {'Name': 'State', 'Value': state},
                {'Name': 'WorkerId', 'Value': worker_id}
            ]
        )
    
    def emit_job_execution_time(
        self,
        job_id: str,
        worker_id: str,
        duration_ms: float,
        state: str
    ) -> None:
        """Emit JobExecutionTime metric with duration.
        
        Args:
            job_id: Job identifier
            worker_id: Worker instance identifier
            duration_ms: Execution duration in milliseconds
            state: Final job state (completed, failed, dead)
            
        Raises:
            ClientError: If CloudWatch operation fails
        """
        self._put_metric(
            metric_name='JobExecutionTime',
            value=duration_ms,
            unit='Milliseconds',
            dimensions=[
                {'Name': 'State', 'Value': state},
                {'Name': 'WorkerId', 'Value': worker_id}
            ]
        )
    
    def emit_worker_count(self, count: int) -> None:
        """Emit WorkerCount metric.
        
        Args:
            count: Number of active workers
            
        Raises:
            ClientError: If CloudWatch operation fails
        """
        self._put_metric(
            metric_name='WorkerCount',
            value=count,
            unit='Count',
            dimensions=[]
        )
    
    def emit_queue_depth(self, queue_name: str, depth: int) -> None:
        """Emit QueueDepth metric.
        
        Args:
            queue_name: Name of the queue (main or dlq)
            depth: Number of messages in queue
            
        Raises:
            ClientError: If CloudWatch operation fails
        """
        self._put_metric(
            metric_name='QueueDepth',
            value=depth,
            unit='Count',
            dimensions=[
                {'Name': 'QueueName', 'Value': queue_name}
            ]
        )
    
    def _put_metric(
        self,
        metric_name: str,
        value: float,
        unit: str,
        dimensions: List[Dict[str, str]]
    ) -> None:
        """Put a single metric data point to CloudWatch.
        
        Args:
            metric_name: Name of the metric
            value: Metric value
            unit: Unit of measurement
            dimensions: List of dimension dictionaries
            
        Raises:
            ClientError: If CloudWatch operation fails
        """
        try:
            metric_data = {
                'MetricName': metric_name,
                'Value': value,
                'Unit': unit,
                'Timestamp': datetime.utcnow(),
                'Dimensions': dimensions
            }
            
            self.client.put_metric_data(
                Namespace=self.NAMESPACE,
                MetricData=[metric_data]
            )
        except ClientError as e:
            # Log error but don't fail the operation
            # Metrics are best-effort
            print(f"Warning: Failed to emit metric {metric_name}: {e}")
    
    def put_metrics_batch(self, metrics: List[Dict]) -> None:
        """Put multiple metric data points to CloudWatch in a single call.
        
        Args:
            metrics: List of metric dictionaries with keys:
                     metric_name, value, unit, dimensions
            
        Raises:
            ClientError: If CloudWatch operation fails
        """
        try:
            metric_data = []
            
            for metric in metrics:
                metric_data.append({
                    'MetricName': metric['metric_name'],
                    'Value': metric['value'],
                    'Unit': metric['unit'],
                    'Timestamp': datetime.utcnow(),
                    'Dimensions': metric.get('dimensions', [])
                })
            
            # CloudWatch allows up to 20 metrics per call
            for i in range(0, len(metric_data), 20):
                batch = metric_data[i:i+20]
                self.client.put_metric_data(
                    Namespace=self.NAMESPACE,
                    MetricData=batch
                )
        except ClientError as e:
            # Log error but don't fail the operation
            print(f"Warning: Failed to emit metrics batch: {e}")
