"""Secure credential handling utilities for QueueCTL."""

import os
from typing import Optional, Dict
import boto3
from botocore.exceptions import NoCredentialsError, PartialCredentialsError, ClientError


class CredentialError(Exception):
    """Exception raised for credential-related errors."""
    pass


class CredentialManager:
    """Manages AWS credentials using boto3 credential chain.
    
    This class follows AWS best practices by:
    1. Using boto3's default credential chain (no hardcoded keys)
    2. Checking for credential availability before operations
    3. Providing helpful error messages for missing credentials
    """
    
    @staticmethod
    def check_credentials() -> Dict[str, str]:
        """Check if AWS credentials are available and valid.
        
        Uses boto3's credential chain in the following order:
        1. Environment variables (AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY)
        2. Shared credential file (~/.aws/credentials)
        3. AWS config file (~/.aws/config)
        4. IAM role (when running on EC2)
        5. Container credentials (when running on ECS)
        
        Returns:
            Dict[str, str]: Dictionary with credential information
            
        Raises:
            CredentialError: If credentials are not available or invalid
        """
        try:
            # Create a session to check credentials
            session = boto3.Session()
            credentials = session.get_credentials()
            
            if credentials is None:
                raise CredentialError(
                    "AWS credentials not found. Please configure credentials using one of:\n"
                    "  1. Environment variables: AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY\n"
                    "  2. AWS credentials file: Run 'aws configure' to set up credentials\n"
                    "  3. IAM role: Attach an IAM role if running on EC2\n"
                    "  4. AWS SSO: Run 'aws sso login' if using AWS SSO\n"
                    "\nFor more information, visit: "
                    "https://docs.aws.amazon.com/cli/latest/userguide/cli-configure-files.html"
                )
            
            # Get frozen credentials to check if they're valid
            frozen_creds = credentials.get_frozen_credentials()
            
            if not frozen_creds.access_key:
                raise CredentialError(
                    "AWS access key not found in credentials. "
                    "Please check your credential configuration."
                )
            
            # Try to make a simple API call to verify credentials work
            try:
                sts = session.client('sts')
                identity = sts.get_caller_identity()
                
                return {
                    'account': identity.get('Account', 'unknown'),
                    'user_id': identity.get('UserId', 'unknown'),
                    'arn': identity.get('Arn', 'unknown'),
                    'source': CredentialManager._get_credential_source(session)
                }
            except ClientError as e:
                error_code = e.response.get('Error', {}).get('Code', 'Unknown')
                if error_code == 'InvalidClientTokenId':
                    raise CredentialError(
                        "AWS credentials are invalid. The access key ID does not exist. "
                        "Please check your credentials and try again."
                    )
                elif error_code == 'SignatureDoesNotMatch':
                    raise CredentialError(
                        "AWS credentials are invalid. The secret access key is incorrect. "
                        "Please check your credentials and try again."
                    )
                elif error_code == 'AccessDenied':
                    raise CredentialError(
                        "AWS credentials do not have permission to verify identity. "
                        "The credentials may be valid but lack sts:GetCallerIdentity permission."
                    )
                else:
                    raise CredentialError(
                        f"Failed to verify AWS credentials: {e}"
                    )
                    
        except NoCredentialsError:
            raise CredentialError(
                "AWS credentials not found. Please configure credentials using one of:\n"
                "  1. Environment variables: AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY\n"
                "  2. AWS credentials file: Run 'aws configure' to set up credentials\n"
                "  3. IAM role: Attach an IAM role if running on EC2\n"
                "  4. AWS SSO: Run 'aws sso login' if using AWS SSO\n"
                "\nFor more information, visit: "
                "https://docs.aws.amazon.com/cli/latest/userguide/cli-configure-files.html"
            )
        except PartialCredentialsError as e:
            raise CredentialError(
                f"Incomplete AWS credentials found: {e}\n"
                "Please ensure both AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY are set."
            )
    
    @staticmethod
    def _get_credential_source(session: boto3.Session) -> str:
        """Determine the source of credentials.
        
        Args:
            session: boto3 Session object
            
        Returns:
            str: Description of credential source
        """
        credentials = session.get_credentials()
        
        # Check environment variables
        if os.environ.get('AWS_ACCESS_KEY_ID'):
            return "environment variables"
        
        # Check if using IAM role (common on EC2)
        if credentials.method == 'iam-role':
            return "IAM role"
        
        # Check if using container credentials (ECS)
        if os.environ.get('AWS_CONTAINER_CREDENTIALS_RELATIVE_URI'):
            return "container credentials (ECS)"
        
        # Check if using SSO
        if credentials.method == 'sso':
            return "AWS SSO"
        
        # Check if using shared credentials file
        if os.path.exists(os.path.expanduser('~/.aws/credentials')):
            return "shared credentials file (~/.aws/credentials)"
        
        return "unknown source"
    
    @staticmethod
    def check_region() -> str:
        """Check if AWS region is configured.
        
        Returns:
            str: AWS region name
            
        Raises:
            CredentialError: If region is not configured
        """
        # Check environment variable first
        region = os.environ.get('AWS_REGION') or os.environ.get('AWS_DEFAULT_REGION')
        
        if region:
            return region
        
        # Check boto3 session
        session = boto3.Session()
        region = session.region_name
        
        if not region:
            raise CredentialError(
                "AWS region not configured. Please set the region using one of:\n"
                "  1. Environment variable: AWS_REGION or AWS_DEFAULT_REGION\n"
                "  2. AWS config file: Run 'aws configure' and set default region\n"
                "  3. Pass --region flag to AWS CLI commands\n"
                "\nExample: export AWS_REGION=us-east-1"
            )
        
        return region
    
    @staticmethod
    def get_credential_info() -> str:
        """Get formatted credential information for display.
        
        Returns:
            str: Formatted credential information
        """
        try:
            cred_info = CredentialManager.check_credentials()
            region = CredentialManager.check_region()
            
            info = [
                "AWS Credentials:",
                f"  Account: {cred_info['account']}",
                f"  User/Role: {cred_info['arn']}",
                f"  Source: {cred_info['source']}",
                f"  Region: {region}",
            ]
            
            return "\n".join(info)
        except CredentialError as e:
            return f"Credential check failed: {e}"
    
    @staticmethod
    def verify_permissions(required_services: list) -> Dict[str, bool]:
        """Verify that credentials have access to required AWS services.
        
        Args:
            required_services: List of AWS service names (e.g., ['sqs', 'dynamodb'])
            
        Returns:
            Dict[str, bool]: Dictionary mapping service names to access status
        """
        session = boto3.Session()
        results = {}
        
        for service in required_services:
            try:
                # Try to create a client for the service
                client = session.client(service)
                
                # Make a simple API call to verify access
                # Different services have different "list" or "describe" operations
                if service == 'sqs':
                    client.list_queues(MaxResults=1)
                elif service == 'dynamodb':
                    client.list_tables(Limit=1)
                elif service == 'ec2':
                    client.describe_instances(MaxResults=5)
                elif service == 'ssm':
                    client.describe_parameters(MaxResults=1)
                elif service == 'logs':
                    client.describe_log_groups(limit=1)
                elif service == 'cloudwatch':
                    client.list_metrics(MaxRecords=1)
                
                results[service] = True
            except ClientError as e:
                error_code = e.response.get('Error', {}).get('Code', 'Unknown')
                if error_code in ['AccessDenied', 'UnauthorizedOperation']:
                    results[service] = False
                else:
                    # Other errors might not be permission-related
                    results[service] = None
            except Exception:
                results[service] = None
        
        return results
