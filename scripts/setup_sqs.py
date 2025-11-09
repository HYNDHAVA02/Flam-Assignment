#!/usr/bin/env python3
"""
Script to provision SQS queues for QueueCTL system.
Creates Main Queue and DLQ with appropriate configuration.
"""

import boto3
import sys
import json
from botocore.exceptions import ClientError


def create_sqs_queues(region='us-east-1'):
    """
    Create SQS Main Queue and Dead Letter Queue.
    
    Returns:
        dict: Dictionary containing queue URLs and ARNs
    """
    sqs = boto3.client('sqs', region_name=region)
    
    results = {}
    
    try:
        # Create Dead Letter Queue first
        print("Creating Dead Letter Queue (queuectl-dlq)...")
        dlq_response = sqs.create_queue(
            QueueName='queuectl-dlq',
            Attributes={
                'MessageRetentionPeriod': '1209600',  # 14 days (maximum)
                'SqsManagedSseEnabled': 'true'  # Enable server-side encryption
            }
        )
        dlq_url = dlq_response['QueueUrl']
        print(f"✓ DLQ created: {dlq_url}")
        
        # Get DLQ ARN
        dlq_attrs = sqs.get_queue_attributes(
            QueueUrl=dlq_url,
            AttributeNames=['QueueArn']
        )
        dlq_arn = dlq_attrs['Attributes']['QueueArn']
        print(f"✓ DLQ ARN: {dlq_arn}")
        
        results['dlq_url'] = dlq_url
        results['dlq_arn'] = dlq_arn
        
        # Create Main Queue with redrive policy
        print("\nCreating Main Queue (queuectl-main)...")
        
        # Configure redrive policy to send failed messages to DLQ
        redrive_policy = {
            'deadLetterTargetArn': dlq_arn,
            'maxReceiveCount': '3'  # Will be overridden by SSM config
        }
        
        main_response = sqs.create_queue(
            QueueName='queuectl-main',
            Attributes={
                'MessageRetentionPeriod': '1209600',  # 14 days
                'VisibilityTimeout': '300',  # 5 minutes
                'ReceiveMessageWaitTimeSeconds': '20',  # Enable long polling
                'RedrivePolicy': json.dumps(redrive_policy),
                'SqsManagedSseEnabled': 'true'  # Enable server-side encryption
            }
        )
        main_url = main_response['QueueUrl']
        print(f"✓ Main Queue created: {main_url}")
        
        # Get Main Queue ARN
        main_attrs = sqs.get_queue_attributes(
            QueueUrl=main_url,
            AttributeNames=['QueueArn']
        )
        main_arn = main_attrs['Attributes']['QueueArn']
        print(f"✓ Main Queue ARN: {main_arn}")
        
        results['main_queue_url'] = main_url
        results['main_queue_arn'] = main_arn
        
        print("\n" + "="*60)
        print("SQS Queues provisioned successfully!")
        print("="*60)
        print(f"Main Queue URL: {main_url}")
        print(f"Main Queue ARN: {main_arn}")
        print(f"DLQ URL: {dlq_url}")
        print(f"DLQ ARN: {dlq_arn}")
        print("="*60)
        
        return results
        
    except ClientError as e:
        error_code = e.response['Error']['Code']
        if error_code == 'QueueAlreadyExists':
            print(f"Error: Queue already exists. Delete existing queues first or use existing ones.")
            # Try to get existing queue URLs
            try:
                main_url = sqs.get_queue_url(QueueName='queuectl-main')['QueueUrl']
                dlq_url = sqs.get_queue_url(QueueName='queuectl-dlq')['QueueUrl']
                print(f"Existing Main Queue: {main_url}")
                print(f"Existing DLQ: {dlq_url}")
            except:
                pass
        else:
            print(f"AWS Error: {e}")
        sys.exit(1)
    except Exception as e:
        print(f"Unexpected error: {e}")
        sys.exit(1)


def main():
    """Main entry point for the script."""
    import argparse
    
    parser = argparse.ArgumentParser(
        description='Provision SQS queues for QueueCTL system'
    )
    parser.add_argument(
        '--region',
        default='us-east-1',
        help='AWS region (default: us-east-1)'
    )
    parser.add_argument(
        '--output',
        help='Output file path for queue configuration (JSON format)'
    )
    
    args = parser.parse_args()
    
    print("QueueCTL - SQS Queue Provisioning")
    print("="*60)
    print(f"Region: {args.region}")
    print("="*60 + "\n")
    
    results = create_sqs_queues(region=args.region)
    
    # Save to output file if specified
    if args.output:
        with open(args.output, 'w') as f:
            json.dump(results, f, indent=2)
        print(f"\n✓ Configuration saved to: {args.output}")
    
    return results


if __name__ == '__main__':
    main()
