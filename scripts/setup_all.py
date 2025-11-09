#!/usr/bin/env python3
"""
Master setup script for QueueCTL system.
Orchestrates provisioning of all AWS resources in the correct order.
"""

import sys
import json
import argparse
from pathlib import Path

# Import individual setup modules
try:
    from setup_sqs import create_sqs_queues
    from setup_dynamodb import create_dynamodb_table
    from setup_iam import create_iam_role
    from setup_ssm import create_ssm_parameters
except ImportError:
    # If running as script, add current directory to path
    import os
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    from setup_sqs import create_sqs_queues
    from setup_dynamodb import create_dynamodb_table
    from setup_iam import create_iam_role
    from setup_ssm import create_ssm_parameters


def print_header(title):
    """Print a formatted header."""
    print("\n" + "="*70)
    print(f"  {title}")
    print("="*70 + "\n")


def print_step(step_num, total_steps, description):
    """Print a step indicator."""
    print(f"\n[Step {step_num}/{total_steps}] {description}")
    print("-"*70)


def save_configuration(config, output_file):
    """Save configuration to JSON file."""
    try:
        output_path = Path(output_file)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        
        with open(output_path, 'w') as f:
            json.dump(config, f, indent=2)
        
        print(f"\n✓ Configuration saved to: {output_file}")
        return True
    except Exception as e:
        print(f"\n✗ Error saving configuration: {e}")
        return False


def rollback_resources(created_resources, region):
    """
    Attempt to rollback created resources on failure.
    
    Args:
        created_resources: Dictionary of created resources
        region: AWS region
    """
    print("\n" + "!"*70)
    print("  ROLLBACK: Attempting to clean up created resources")
    print("!"*70)
    
    import boto3
    
    # Rollback IAM resources
    if 'iam' in created_resources:
        try:
            print("\nRolling back IAM resources...")
            iam = boto3.client('iam')
            
            role_name = created_resources['iam'].get('role_name')
            instance_profile_name = created_resources['iam'].get('instance_profile_name')
            
            if role_name and instance_profile_name:
                # Remove role from instance profile
                try:
                    iam.remove_role_from_instance_profile(
                        InstanceProfileName=instance_profile_name,
                        RoleName=role_name
                    )
                    print(f"  ✓ Removed role from instance profile")
                except:
                    pass
                
                # Delete instance profile
                try:
                    iam.delete_instance_profile(InstanceProfileName=instance_profile_name)
                    print(f"  ✓ Deleted instance profile: {instance_profile_name}")
                except:
                    pass
            
            if role_name:
                # Delete inline policies
                try:
                    iam.delete_role_policy(
                        RoleName=role_name,
                        PolicyName='queuectl-worker-policy'
                    )
                    print(f"  ✓ Deleted inline policy")
                except:
                    pass
                
                # Delete role
                try:
                    iam.delete_role(RoleName=role_name)
                    print(f"  ✓ Deleted role: {role_name}")
                except:
                    pass
        except Exception as e:
            print(f"  ✗ Error rolling back IAM: {e}")
    
    # Rollback DynamoDB table
    if 'dynamodb' in created_resources:
        try:
            print("\nRolling back DynamoDB table...")
            dynamodb = boto3.client('dynamodb', region_name=region)
            table_name = created_resources['dynamodb'].get('table_name')
            
            if table_name:
                dynamodb.delete_table(TableName=table_name)
                print(f"  ✓ Deleted table: {table_name}")
        except Exception as e:
            print(f"  ✗ Error rolling back DynamoDB: {e}")
    
    # Rollback SQS queues
    if 'sqs' in created_resources:
        try:
            print("\nRolling back SQS queues...")
            sqs = boto3.client('sqs', region_name=region)
            
            main_url = created_resources['sqs'].get('main_queue_url')
            dlq_url = created_resources['sqs'].get('dlq_url')
            
            if main_url:
                sqs.delete_queue(QueueUrl=main_url)
                print(f"  ✓ Deleted main queue")
            
            if dlq_url:
                sqs.delete_queue(QueueUrl=dlq_url)
                print(f"  ✓ Deleted DLQ")
        except Exception as e:
            print(f"  ✗ Error rolling back SQS: {e}")
    
    # Note: SSM parameters are not rolled back as they're harmless
    
    print("\nRollback complete. Some resources may need manual cleanup.")


def setup_all(region='us-east-1', output_file='queuectl-config.json', skip_rollback=False):
    """
    Orchestrate setup of all QueueCTL AWS resources.
    
    Args:
        region: AWS region
        output_file: Path to save configuration file
        skip_rollback: Skip rollback on failure
    
    Returns:
        dict: Complete configuration
    """
    print_header("QueueCTL - Complete Infrastructure Setup")
    print(f"Region: {region}")
    print(f"Configuration output: {output_file}")
    
    config = {
        'region': region,
        'resources': {}
    }
    
    created_resources = {}
    total_steps = 4
    
    try:
        # Step 1: Create IAM role (must be first for EC2 instances)
        print_step(1, total_steps, "Creating IAM Role and Policies")
        iam_config = create_iam_role(region=region)
        config['resources']['iam'] = iam_config
        created_resources['iam'] = iam_config
        print("✓ IAM resources created successfully")
        
        # Step 2: Create DynamoDB table
        print_step(2, total_steps, "Creating DynamoDB Table")
        dynamodb_config = create_dynamodb_table(region=region)
        config['resources']['dynamodb'] = dynamodb_config
        created_resources['dynamodb'] = dynamodb_config
        print("✓ DynamoDB table created successfully")
        
        # Step 3: Create SQS queues
        print_step(3, total_steps, "Creating SQS Queues")
        sqs_config = create_sqs_queues(region=region)
        config['resources']['sqs'] = sqs_config
        created_resources['sqs'] = sqs_config
        print("✓ SQS queues created successfully")
        
        # Step 4: Initialize SSM parameters
        print_step(4, total_steps, "Initializing SSM Parameters")
        ssm_config = create_ssm_parameters(region=region)
        config['resources']['ssm'] = ssm_config
        print("✓ SSM parameters initialized successfully")
        
        # Save configuration
        print_header("Saving Configuration")
        if save_configuration(config, output_file):
            print("✓ Configuration file created")
        
        # Print summary
        print_header("Setup Complete!")
        print("All QueueCTL infrastructure has been provisioned successfully.\n")
        
        print("Resource Summary:")
        print("-"*70)
        print(f"IAM Role: {iam_config['role_name']}")
        print(f"  ARN: {iam_config['role_arn']}")
        print(f"  Instance Profile: {iam_config['instance_profile_name']}")
        print()
        print(f"DynamoDB Table: {dynamodb_config['table_name']}")
        print(f"  ARN: {dynamodb_config['table_arn']}")
        print(f"  GSI: {dynamodb_config['gsi_name']}")
        print()
        print(f"SQS Main Queue: queuectl-main")
        print(f"  URL: {sqs_config['main_queue_url']}")
        print(f"SQS Dead Letter Queue: queuectl-dlq")
        print(f"  URL: {sqs_config['dlq_url']}")
        print()
        print(f"SSM Parameters: {len(ssm_config)} parameters created")
        for param_name in sorted(ssm_config.keys()):
            print(f"  {param_name}")
        print("-"*70)
        
        print("\nNext Steps:")
        print("1. Install the QueueCTL CLI: pip install -e .")
        print("2. Configure AWS credentials: aws configure")
        print("3. Start workers: queuectl worker start --count 3")
        print("4. Enqueue a job: queuectl enqueue '{\"id\":\"test1\",\"command\":\"echo hello\"}'")
        print("5. Check status: queuectl status")
        
        print("\n" + "="*70)
        
        return config
        
    except KeyboardInterrupt:
        print("\n\nSetup interrupted by user.")
        if not skip_rollback:
            rollback_resources(created_resources, region)
        sys.exit(1)
        
    except Exception as e:
        print(f"\n\n✗ Setup failed: {e}")
        print("\nError occurred during setup.")
        
        if not skip_rollback:
            rollback_resources(created_resources, region)
        else:
            print("\nSkipping rollback. You may need to manually clean up resources.")
        
        sys.exit(1)


def main():
    """Main entry point for the script."""
    parser = argparse.ArgumentParser(
        description='Complete infrastructure setup for QueueCTL system',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Setup with default settings
  python setup_all.py

  # Setup in specific region
  python setup_all.py --region us-west-2

  # Setup with custom output file
  python setup_all.py --output my-config.json

  # Setup without rollback on failure
  python setup_all.py --skip-rollback
        """
    )
    
    parser.add_argument(
        '--region',
        default='us-east-1',
        help='AWS region (default: us-east-1)'
    )
    parser.add_argument(
        '--output',
        default='queuectl-config.json',
        help='Output file path for configuration (default: queuectl-config.json)'
    )
    parser.add_argument(
        '--skip-rollback',
        action='store_true',
        help='Skip automatic rollback on failure'
    )
    
    args = parser.parse_args()
    
    # Run setup
    setup_all(
        region=args.region,
        output_file=args.output,
        skip_rollback=args.skip_rollback
    )


if __name__ == '__main__':
    main()
