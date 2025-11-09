#!/usr/bin/env python3
"""
Script to provision DynamoDB table for QueueCTL system.
Creates job store table with GSI for state-based queries.
"""

import boto3
import sys
import json
import time
from botocore.exceptions import ClientError


def create_dynamodb_table(region='us-east-1'):
    """
    Create DynamoDB table for job storage.
    
    Returns:
        dict: Dictionary containing table name and ARN
    """
    dynamodb = boto3.client('dynamodb', region_name=region)
    
    table_name = 'queuectl-jobs'
    
    try:
        print(f"Creating DynamoDB table ({table_name})...")
        
        response = dynamodb.create_table(
            TableName=table_name,
            # Partition key: job ID
            KeySchema=[
                {
                    'AttributeName': 'id',
                    'KeyType': 'HASH'  # Partition key
                }
            ],
            # Define attributes used in keys and indexes
            AttributeDefinitions=[
                {
                    'AttributeName': 'id',
                    'AttributeType': 'S'  # String
                },
                {
                    'AttributeName': 'state',
                    'AttributeType': 'S'  # String
                },
                {
                    'AttributeName': 'updated_at',
                    'AttributeType': 'S'  # String (ISO 8601 timestamp)
                }
            ],
            # Global Secondary Index for querying by state
            GlobalSecondaryIndexes=[
                {
                    'IndexName': 'state-updated_at-index',
                    'KeySchema': [
                        {
                            'AttributeName': 'state',
                            'KeyType': 'HASH'  # Partition key
                        },
                        {
                            'AttributeName': 'updated_at',
                            'KeyType': 'RANGE'  # Sort key
                        }
                    ],
                    'Projection': {
                        'ProjectionType': 'ALL'  # Include all attributes
                    }
                }
            ],
            # On-demand billing for variable workloads
            BillingMode='PAY_PER_REQUEST',
            # Enable encryption at rest
            SSESpecification={
                'Enabled': True,
                'SSEType': 'KMS'  # Use AWS managed KMS key
            },
            Tags=[
                {
                    'Key': 'Application',
                    'Value': 'QueueCTL'
                },
                {
                    'Key': 'ManagedBy',
                    'Value': 'setup-script'
                }
            ]
        )
        
        table_arn = response['TableDescription']['TableArn']
        print(f"✓ Table creation initiated: {table_name}")
        print(f"✓ Table ARN: {table_arn}")
        
        # Wait for table to become active
        print("\nWaiting for table to become active...")
        waiter = dynamodb.get_waiter('table_exists')
        waiter.wait(
            TableName=table_name,
            WaiterConfig={
                'Delay': 5,
                'MaxAttempts': 20
            }
        )
        
        # Verify GSI is active
        print("Waiting for GSI to become active...")
        max_attempts = 30
        for attempt in range(max_attempts):
            table_desc = dynamodb.describe_table(TableName=table_name)
            gsi_status = table_desc['Table']['GlobalSecondaryIndexes'][0]['IndexStatus']
            
            if gsi_status == 'ACTIVE':
                print(f"✓ GSI is active")
                break
            
            print(f"  GSI status: {gsi_status} (attempt {attempt + 1}/{max_attempts})")
            time.sleep(5)
        else:
            print("Warning: GSI did not become active within expected time")
        
        results = {
            'table_name': table_name,
            'table_arn': table_arn,
            'gsi_name': 'state-updated_at-index'
        }
        
        print("\n" + "="*60)
        print("DynamoDB table provisioned successfully!")
        print("="*60)
        print(f"Table Name: {table_name}")
        print(f"Table ARN: {table_arn}")
        print(f"GSI Name: state-updated_at-index")
        print(f"Billing Mode: PAY_PER_REQUEST")
        print(f"Encryption: Enabled (KMS)")
        print("="*60)
        
        return results
        
    except ClientError as e:
        error_code = e.response['Error']['Code']
        if error_code == 'ResourceInUseException':
            print(f"Error: Table '{table_name}' already exists.")
            # Try to get existing table info
            try:
                table_desc = dynamodb.describe_table(TableName=table_name)
                table_arn = table_desc['Table']['TableArn']
                print(f"Existing table ARN: {table_arn}")
                return {
                    'table_name': table_name,
                    'table_arn': table_arn,
                    'gsi_name': 'state-updated_at-index'
                }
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
        description='Provision DynamoDB table for QueueCTL system'
    )
    parser.add_argument(
        '--region',
        default='us-east-1',
        help='AWS region (default: us-east-1)'
    )
    parser.add_argument(
        '--output',
        help='Output file path for table configuration (JSON format)'
    )
    
    args = parser.parse_args()
    
    print("QueueCTL - DynamoDB Table Provisioning")
    print("="*60)
    print(f"Region: {args.region}")
    print("="*60 + "\n")
    
    results = create_dynamodb_table(region=args.region)
    
    # Save to output file if specified
    if args.output:
        with open(args.output, 'w') as f:
            json.dump(results, f, indent=2)
        print(f"\n✓ Configuration saved to: {args.output}")
    
    return results


if __name__ == '__main__':
    main()
