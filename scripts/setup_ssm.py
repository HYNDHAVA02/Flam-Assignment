#!/usr/bin/env python3
"""
Script to initialize SSM parameters for QueueCTL system.
Creates all required configuration parameters with default values.
"""

import boto3
import sys
import json
from botocore.exceptions import ClientError


# Default parameter values
DEFAULT_PARAMETERS = {
    '/queuectl/max_retries': {
        'value': '3',
        'description': 'Maximum retry attempts before moving job to DLQ'
    },
    '/queuectl/backoff_base': {
        'value': '2',
        'description': 'Base for exponential backoff calculation (delay = base ^ attempts)'
    },
    '/queuectl/poll_interval': {
        'value': '5',
        'description': 'Seconds between SQS poll attempts'
    },
    '/queuectl/worker_count': {
        'value': '3',
        'description': 'Default number of worker instances to launch'
    },
    '/queuectl/visibility_timeout': {
        'value': '300',
        'description': 'SQS message visibility timeout in seconds (5 minutes)'
    },
    '/queuectl/max_runtime': {
        'value': '3600',
        'description': 'Maximum job execution time in seconds (1 hour)'
    }
}


def create_ssm_parameters(region='us-east-1', overwrite=False):
    """
    Create SSM parameters for QueueCTL configuration.
    
    Args:
        region: AWS region
        overwrite: Whether to overwrite existing parameters
    
    Returns:
        dict: Dictionary containing parameter names and values
    """
    ssm = boto3.client('ssm', region_name=region)
    
    results = {}
    created_count = 0
    skipped_count = 0
    
    print("Creating SSM parameters...\n")
    
    for param_name, param_config in DEFAULT_PARAMETERS.items():
        try:
            ssm.put_parameter(
                Name=param_name,
                Description=param_config['description'],
                Value=param_config['value'],
                Type='String',
                Overwrite=overwrite,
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
            
            print(f"✓ Created: {param_name} = {param_config['value']}")
            print(f"  Description: {param_config['description']}")
            
            results[param_name] = param_config['value']
            created_count += 1
            
        except ClientError as e:
            error_code = e.response['Error']['Code']
            if error_code == 'ParameterAlreadyExists':
                print(f"⊙ Skipped: {param_name} (already exists)")
                # Get existing value
                try:
                    response = ssm.get_parameter(Name=param_name)
                    existing_value = response['Parameter']['Value']
                    results[param_name] = existing_value
                    print(f"  Current value: {existing_value}")
                except:
                    results[param_name] = param_config['value']
                skipped_count += 1
            else:
                print(f"✗ Error creating {param_name}: {e}")
                raise
        
        print()  # Blank line between parameters
    
    print("="*60)
    print("SSM parameters initialization complete!")
    print("="*60)
    print(f"Created: {created_count}")
    print(f"Skipped (already exist): {skipped_count}")
    print(f"Total: {len(DEFAULT_PARAMETERS)}")
    print("\nParameter Summary:")
    print("-"*60)
    for param_name, value in results.items():
        print(f"  {param_name}: {value}")
    print("="*60)
    
    if skipped_count > 0 and not overwrite:
        print("\nNote: Use --overwrite flag to update existing parameters")
    
    return results


def verify_parameters(region='us-east-1'):
    """
    Verify all required parameters exist and are accessible.
    
    Returns:
        bool: True if all parameters exist, False otherwise
    """
    ssm = boto3.client('ssm', region_name=region)
    
    print("\nVerifying parameters...")
    all_exist = True
    
    for param_name in DEFAULT_PARAMETERS.keys():
        try:
            response = ssm.get_parameter(Name=param_name)
            value = response['Parameter']['Value']
            print(f"✓ {param_name}: {value}")
        except ClientError as e:
            if e.response['Error']['Code'] == 'ParameterNotFound':
                print(f"✗ {param_name}: NOT FOUND")
                all_exist = False
            else:
                print(f"✗ {param_name}: ERROR - {e}")
                all_exist = False
    
    return all_exist


def main():
    """Main entry point for the script."""
    import argparse
    
    parser = argparse.ArgumentParser(
        description='Initialize SSM parameters for QueueCTL system'
    )
    parser.add_argument(
        '--region',
        default='us-east-1',
        help='AWS region (default: us-east-1)'
    )
    parser.add_argument(
        '--overwrite',
        action='store_true',
        help='Overwrite existing parameters'
    )
    parser.add_argument(
        '--verify',
        action='store_true',
        help='Verify parameters exist without creating them'
    )
    parser.add_argument(
        '--output',
        help='Output file path for parameter configuration (JSON format)'
    )
    
    args = parser.parse_args()
    
    print("QueueCTL - SSM Parameter Initialization")
    print("="*60)
    print(f"Region: {args.region}")
    if args.overwrite:
        print("Mode: Overwrite existing parameters")
    if args.verify:
        print("Mode: Verification only")
    print("="*60 + "\n")
    
    try:
        if args.verify:
            # Just verify parameters
            all_exist = verify_parameters(region=args.region)
            if all_exist:
                print("\n✓ All parameters verified successfully")
                sys.exit(0)
            else:
                print("\n✗ Some parameters are missing")
                sys.exit(1)
        else:
            # Create parameters
            results = create_ssm_parameters(region=args.region, overwrite=args.overwrite)
            
            # Save to output file if specified
            if args.output:
                with open(args.output, 'w') as f:
                    json.dump(results, f, indent=2)
                print(f"\n✓ Configuration saved to: {args.output}")
            
            return results
            
    except Exception as e:
        print(f"\nError: {e}")
        sys.exit(1)


if __name__ == '__main__':
    main()
