#!/usr/bin/env python3
"""
Script to provision IAM roles and policies for QueueCTL system.
Creates Worker IAM role with necessary permissions for EC2 instances.
"""

import boto3
import sys
import json
import time
from botocore.exceptions import ClientError


def create_iam_role(region='us-east-1', account_id=None):
    """
    Create IAM role for QueueCTL workers.
    
    Args:
        region: AWS region for resource ARNs
        account_id: AWS account ID (auto-detected if not provided)
    
    Returns:
        dict: Dictionary containing role ARN and instance profile ARN
    """
    iam = boto3.client('iam')
    
    # Get account ID if not provided
    if not account_id:
        sts = boto3.client('sts')
        account_id = sts.get_caller_identity()['Account']
    
    role_name = 'queuectl-worker-role'
    instance_profile_name = 'queuectl-worker-profile'
    
    results = {}
    
    try:
        # Create trust policy for EC2
        print(f"Creating IAM role ({role_name})...")
        
        trust_policy = {
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Principal": {
                        "Service": "ec2.amazonaws.com"
                    },
                    "Action": "sts:AssumeRole"
                }
            ]
        }
        
        role_response = iam.create_role(
            RoleName=role_name,
            AssumeRolePolicyDocument=json.dumps(trust_policy),
            Description='IAM role for QueueCTL worker EC2 instances',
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
        
        role_arn = role_response['Role']['Arn']
        print(f"✓ Role created: {role_arn}")
        
        results['role_name'] = role_name
        results['role_arn'] = role_arn
        
        # Create inline policy with necessary permissions
        print("\nAttaching inline policy to role...")
        
        policy_document = {
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Sid": "SQSPermissions",
                    "Effect": "Allow",
                    "Action": [
                        "sqs:ReceiveMessage",
                        "sqs:DeleteMessage",
                        "sqs:ChangeMessageVisibility",
                        "sqs:GetQueueAttributes",
                        "sqs:GetQueueUrl"
                    ],
                    "Resource": [
                        f"arn:aws:sqs:{region}:{account_id}:queuectl-main",
                        f"arn:aws:sqs:{region}:{account_id}:queuectl-dlq"
                    ]
                },
                {
                    "Sid": "DynamoDBPermissions",
                    "Effect": "Allow",
                    "Action": [
                        "dynamodb:GetItem",
                        "dynamodb:PutItem",
                        "dynamodb:UpdateItem",
                        "dynamodb:Query"
                    ],
                    "Resource": [
                        f"arn:aws:dynamodb:{region}:{account_id}:table/queuectl-jobs",
                        f"arn:aws:dynamodb:{region}:{account_id}:table/queuectl-jobs/index/*"
                    ]
                },
                {
                    "Sid": "SSMPermissions",
                    "Effect": "Allow",
                    "Action": [
                        "ssm:GetParameter",
                        "ssm:GetParameters"
                    ],
                    "Resource": f"arn:aws:ssm:{region}:{account_id}:parameter/queuectl/*"
                },
                {
                    "Sid": "CloudWatchLogsPermissions",
                    "Effect": "Allow",
                    "Action": [
                        "logs:CreateLogGroup",
                        "logs:CreateLogStream",
                        "logs:PutLogEvents",
                        "logs:DescribeLogStreams"
                    ],
                    "Resource": f"arn:aws:logs:{region}:{account_id}:log-group:/queuectl/*"
                },
                {
                    "Sid": "CloudWatchMetricsPermissions",
                    "Effect": "Allow",
                    "Action": [
                        "cloudwatch:PutMetricData"
                    ],
                    "Resource": "*",
                    "Condition": {
                        "StringEquals": {
                            "cloudwatch:namespace": "QueueCTL"
                        }
                    }
                }
            ]
        }
        
        iam.put_role_policy(
            RoleName=role_name,
            PolicyName='queuectl-worker-policy',
            PolicyDocument=json.dumps(policy_document)
        )
        
        print("✓ Inline policy attached")
        
        # Create instance profile
        print(f"\nCreating instance profile ({instance_profile_name})...")
        
        profile_response = iam.create_instance_profile(
            InstanceProfileName=instance_profile_name,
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
        
        instance_profile_arn = profile_response['InstanceProfile']['Arn']
        print(f"✓ Instance profile created: {instance_profile_arn}")
        
        results['instance_profile_name'] = instance_profile_name
        results['instance_profile_arn'] = instance_profile_arn
        
        # Add role to instance profile
        print("\nAdding role to instance profile...")
        iam.add_role_to_instance_profile(
            InstanceProfileName=instance_profile_name,
            RoleName=role_name
        )
        print("✓ Role added to instance profile")
        
        # Wait a moment for IAM to propagate
        print("\nWaiting for IAM changes to propagate...")
        time.sleep(10)
        
        print("\n" + "="*60)
        print("IAM role and policies provisioned successfully!")
        print("="*60)
        print(f"Role Name: {role_name}")
        print(f"Role ARN: {role_arn}")
        print(f"Instance Profile Name: {instance_profile_name}")
        print(f"Instance Profile ARN: {instance_profile_arn}")
        print("\nPermissions granted:")
        print("  - SQS: ReceiveMessage, DeleteMessage, ChangeMessageVisibility")
        print("  - DynamoDB: GetItem, PutItem, UpdateItem, Query")
        print("  - SSM: GetParameter, GetParameters")
        print("  - CloudWatch Logs: CreateLogGroup, CreateLogStream, PutLogEvents")
        print("  - CloudWatch Metrics: PutMetricData")
        print("="*60)
        
        return results
        
    except ClientError as e:
        error_code = e.response['Error']['Code']
        if error_code == 'EntityAlreadyExists':
            print(f"Error: Role or instance profile already exists.")
            # Try to get existing role info
            try:
                role_info = iam.get_role(RoleName=role_name)
                role_arn = role_info['Role']['Arn']
                print(f"Existing role ARN: {role_arn}")
                
                try:
                    profile_info = iam.get_instance_profile(InstanceProfileName=instance_profile_name)
                    instance_profile_arn = profile_info['InstanceProfile']['Arn']
                    print(f"Existing instance profile ARN: {instance_profile_arn}")
                    
                    return {
                        'role_name': role_name,
                        'role_arn': role_arn,
                        'instance_profile_name': instance_profile_name,
                        'instance_profile_arn': instance_profile_arn
                    }
                except:
                    pass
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
        description='Provision IAM roles and policies for QueueCTL system'
    )
    parser.add_argument(
        '--region',
        default='us-east-1',
        help='AWS region (default: us-east-1)'
    )
    parser.add_argument(
        '--account-id',
        help='AWS account ID (auto-detected if not provided)'
    )
    parser.add_argument(
        '--output',
        help='Output file path for IAM configuration (JSON format)'
    )
    
    args = parser.parse_args()
    
    print("QueueCTL - IAM Role Provisioning")
    print("="*60)
    print(f"Region: {args.region}")
    if args.account_id:
        print(f"Account ID: {args.account_id}")
    print("="*60 + "\n")
    
    results = create_iam_role(region=args.region, account_id=args.account_id)
    
    # Save to output file if specified
    if args.output:
        with open(args.output, 'w') as f:
            json.dump(results, f, indent=2)
        print(f"\n✓ Configuration saved to: {args.output}")
    
    return results


if __name__ == '__main__':
    main()
