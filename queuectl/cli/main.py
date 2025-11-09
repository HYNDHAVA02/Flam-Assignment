"""Main CLI entry point for QueueCTL.

This module provides the command-line interface for managing the QueueCTL
job queue system, including job enqueuing, worker management, status monitoring,
dead letter queue operations, and configuration management.
"""

import json
import logging
import os
import sys
import traceback
from datetime import datetime
from typing import Optional

import click
import boto3
from botocore.exceptions import ClientError, BotoCoreError

from queuectl import __version__
from queuectl.models.job import Job, JobState
from queuectl.models.config import QueueConfig
from queuectl.aws.sqs_client import SQSClient
from queuectl.aws.dynamodb_client import DynamoDBClient
from queuectl.aws.ec2_client import EC2Client
from queuectl.aws.ssm_client import SSMClient
from queuectl.aws.cloudwatch_metrics_client import CloudWatchMetricsClient
from queuectl.logging_utils import StructuredLogger
from queuectl.validation import InputValidator, ValidationError
from queuectl.credentials import CredentialManager, CredentialError


# Environment variables for configuration
MAIN_QUEUE_URL = os.environ.get('QUEUECTL_MAIN_QUEUE_URL', '')
DLQ_URL = os.environ.get('QUEUECTL_DLQ_URL', '')
DYNAMODB_TABLE = os.environ.get('QUEUECTL_DYNAMODB_TABLE', 'queuectl-jobs')
AWS_REGION = os.environ.get('AWS_REGION', 'us-east-1')

# Initialize structured logger for CLI
cli_logger = StructuredLogger('queuectl.cli', context={'component': 'cli'})


def setup_logging(verbose: bool = False):
    """Configure logging for the CLI application.
    
    Args:
        verbose: If True, set log level to DEBUG, otherwise INFO
    """
    log_level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        level=log_level,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    )


def handle_exception(exc_type, exc_value, exc_traceback):
    """Global exception handler for uncaught exceptions.
    
    Args:
        exc_type: Exception type
        exc_value: Exception value
        exc_traceback: Exception traceback
    """
    if issubclass(exc_type, KeyboardInterrupt):
        # Allow keyboard interrupt to exit cleanly
        sys.__excepthook__(exc_type, exc_value, exc_traceback)
        return
    
    # Log the exception
    cli_logger.error(
        "Uncaught exception",
        error=str(exc_value),
        error_type=exc_type.__name__
    )
    
    # Print user-friendly error message
    click.echo(f"\nFatal error: {exc_value}", err=True)
    click.echo("Run with --verbose for detailed error information", err=True)
    
    # Print traceback if in debug mode
    if os.environ.get('QUEUECTL_DEBUG'):
        click.echo("\nTraceback:", err=True)
        traceback.print_exception(exc_type, exc_value, exc_traceback)


# Install global exception handler
sys.excepthook = handle_exception


@click.group()
@click.version_option(version=__version__, prog_name='queuectl')
@click.option('--verbose', is_flag=True, help='Enable verbose logging')
@click.option('--config', type=click.Path(exists=True), default=None,
              help='Path to configuration file (default: searches standard locations)')
@click.pass_context
def cli(ctx, verbose: bool, config: Optional[str]):
    """QueueCTL - Production-grade job queue system on AWS.
    
    QueueCTL provides a reliable, scalable job processing system with automatic
    retry logic, dead-letter queue handling, and comprehensive monitoring.
    
    \b
    Common Commands:
      queuectl enqueue '{"id":"job1","command":"echo hello"}'  # Enqueue a job
      queuectl status                                          # View system status
      queuectl list --state pending                            # List pending jobs
      queuectl worker start --ami-id ami-xxx --count 3         # Start workers
      queuectl worker stop                                     # Stop all workers
      queuectl dlq list                                        # View failed jobs
      queuectl config get max_retries                          # Get config value
    
    \b
    Environment Variables:
      QUEUECTL_MAIN_QUEUE_URL    - Main SQS queue URL (required)
      QUEUECTL_DLQ_URL           - Dead letter queue URL (required)
      QUEUECTL_DYNAMODB_TABLE    - DynamoDB table name (default: queuectl-jobs)
      AWS_REGION                 - AWS region (default: us-east-1)
      QUEUECTL_DEBUG             - Enable debug mode (optional)
    
    For more information, visit: https://github.com/user/queuectl
    """
    # Setup logging
    setup_logging(verbose)
    
    # Store context for commands to use
    ctx.ensure_object(dict)
    ctx.obj['verbose'] = verbose
    ctx.obj['config_path'] = config
    ctx.obj['credentials_checked'] = False
    
    # Try to load configuration file if available
    try:
        from queuectl.config_loader import ConfigLoader
        loaded_config = ConfigLoader.load_config(config)
        ctx.obj['config'] = loaded_config
        
        # Update environment variables from config if not already set
        if not os.environ.get('AWS_REGION'):
            region = ConfigLoader.get_value(loaded_config, 'aws.region')
            if region:
                os.environ['AWS_REGION'] = region
        
        if not os.environ.get('QUEUECTL_MAIN_QUEUE_URL'):
            queue_url = ConfigLoader.get_value(loaded_config, 'sqs.main_queue_url')
            if queue_url:
                os.environ['QUEUECTL_MAIN_QUEUE_URL'] = queue_url
        
        if not os.environ.get('QUEUECTL_DLQ_URL'):
            dlq_url = ConfigLoader.get_value(loaded_config, 'sqs.dlq_url')
            if dlq_url:
                os.environ['QUEUECTL_DLQ_URL'] = dlq_url
        
        if not os.environ.get('QUEUECTL_DYNAMODB_TABLE'):
            table_name = ConfigLoader.get_value(loaded_config, 'dynamodb.table_name')
            if table_name:
                os.environ['QUEUECTL_DYNAMODB_TABLE'] = table_name
        
        if verbose:
            click.echo(f"Loaded configuration from: {config or 'default locations'}")
    
    except Exception as e:
        # Config file is optional, so just log warning
        if verbose:
            click.echo(f"Note: Could not load config file: {e}", err=True)
        ctx.obj['config'] = {}
    
    # Log CLI invocation
    cli_logger.info("QueueCTL CLI started", version=__version__, verbose=verbose)


def check_credentials_and_region():
    """Check AWS credentials and region before executing commands.
    
    Raises:
        SystemExit: If credentials or region are not properly configured
    """
    try:
        # Check credentials
        CredentialManager.check_credentials()
        
        # Check region
        CredentialManager.check_region()
        
    except CredentialError as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


@cli.command()
def credentials():
    """Display AWS credential information and configuration.
    
    Shows the current AWS credentials being used, their source,
    and the configured region. Useful for troubleshooting authentication issues.
    
    \b
    Example:
      queuectl credentials
    """
    try:
        info = CredentialManager.get_credential_info()
        click.echo("\n🔐 AWS Credentials Information\n")
        click.echo(info)
        click.echo("\n✓ Credentials are properly configured")
        click.echo("\n💡 Tip: If you see errors, check:")
        click.echo("   • ~/.aws/credentials file exists")
        click.echo("   • AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY env vars")
        click.echo("   • IAM role if running on EC2")
    except Exception as e:
        click.echo(f"✗ Error retrieving credential information: {e}", err=True)
        click.echo("\n💡 Troubleshooting:", err=True)
        click.echo("   1. Run: aws configure", err=True)
        click.echo("   2. Or set environment variables:", err=True)
        click.echo("      export AWS_ACCESS_KEY_ID=your_key", err=True)
        click.echo("      export AWS_SECRET_ACCESS_KEY=your_secret", err=True)
        click.echo("   3. See docs/CREDENTIALS.md for more help", err=True)
        sys.exit(1)


@cli.command()
@click.argument('job_json', type=str)
def enqueue(job_json: str):
    """Enqueue a job for execution.
    
    JOB_JSON should be a JSON string with 'id' and 'command' fields.
    The job will be added to the queue and executed by available workers.
    
    \b
    Required Fields:
      id       - Unique job identifier (alphanumeric, max 128 chars)
      command  - Shell command to execute
    
    \b
    Examples:
      queuectl enqueue '{"id":"job1","command":"echo hello"}'
      queuectl enqueue '{"id":"backup-db","command":"pg_dump mydb > backup.sql"}'
      queuectl enqueue '{"id":"process-data","command":"python process.py --input data.csv"}'
    
    The command will return immediately after enqueuing. Use 'queuectl status'
    or 'queuectl list' to monitor job progress.
    """
    # Check credentials before proceeding
    check_credentials_and_region()
    
    cli_logger.info("Enqueue command invoked")
    try:
        # Parse job JSON input
        try:
            job_data = json.loads(job_json)
        except json.JSONDecodeError as e:
            click.echo(f"✗ Invalid JSON format: {e}", err=True)
            click.echo("\nExpected format:", err=True)
            click.echo('  {"id":"job1","command":"echo hello"}', err=True)
            click.echo("\nTip: Make sure to use double quotes and escape special characters", err=True)
            sys.exit(1)
        
        # Validate required fields
        if 'id' not in job_data:
            click.echo("✗ Missing required field: 'id'", err=True)
            click.echo("\nJob JSON must contain both 'id' and 'command' fields", err=True)
            click.echo('Example: {"id":"job1","command":"echo hello"}', err=True)
            sys.exit(1)
        
        if 'command' not in job_data:
            click.echo("✗ Missing required field: 'command'", err=True)
            click.echo("\nJob JSON must contain both 'id' and 'command' fields", err=True)
            click.echo('Example: {"id":"job1","command":"echo hello"}', err=True)
            sys.exit(1)
        
        job_id = job_data['id']
        command = job_data['command']
        
        # Validate job ID format
        try:
            InputValidator.validate_job_id(job_id)
        except ValidationError as e:
            click.echo(f"Error: {e}", err=True)
            sys.exit(1)
        
        # Validate and sanitize command
        try:
            InputValidator.validate_command(command)
            command = InputValidator.sanitize_command(command)
        except ValidationError as e:
            click.echo(f"Error: {e}", err=True)
            sys.exit(1)
        
        # Check environment configuration
        if not MAIN_QUEUE_URL:
            click.echo("✗ Configuration Error: QUEUECTL_MAIN_QUEUE_URL not set", err=True)
            click.echo("\nPlease set the environment variable or create a config file:", err=True)
            click.echo("  export QUEUECTL_MAIN_QUEUE_URL='https://sqs.us-east-1.amazonaws.com/.../queuectl-main'", err=True)
            click.echo("\nOr create config.yaml with your queue URL", err=True)
            click.echo("See docs/CONFIGURATION.md for details", err=True)
            sys.exit(1)
        
        # Load configuration from SSM to get max_retries
        try:
            config = QueueConfig.load_from_ssm()
            max_retries = config.max_retries
        except Exception as e:
            click.echo(f"Warning: Could not load config from SSM, using default max_retries=3: {e}", err=True)
            max_retries = 3
        
        # Create job instance
        now = datetime.utcnow()
        job = Job(
            id=job_id,
            command=command,
            state=JobState.PENDING,
            attempts=0,
            max_retries=max_retries,
            created_at=now,
            updated_at=now
        )
        
        # Initialize AWS clients
        dynamodb_client = DynamoDBClient(DYNAMODB_TABLE)
        sqs_client = SQSClient(MAIN_QUEUE_URL)
        metrics_client = CloudWatchMetricsClient()
        
        # Validate job ID uniqueness by checking DynamoDB
        try:
            existing_job = dynamodb_client.get_job(job_id)
            if existing_job:
                click.echo(f"✗ Duplicate Job ID: '{job_id}' already exists", err=True)
                click.echo(f"\nExisting job state: {existing_job.state.value}", err=True)
                click.echo(f"Created at: {existing_job.created_at}", err=True)
                click.echo("\nTip: Use a unique job ID or check existing jobs with: queuectl list", err=True)
                sys.exit(1)
        except ValueError as e:
            click.echo(f"✗ Validation Error: {e}", err=True)
            sys.exit(1)
        except ClientError as e:
            error_code = e.response.get('Error', {}).get('Code', 'Unknown')
            click.echo(f"✗ AWS Error: Could not check job uniqueness ({error_code})", err=True)
            if error_code == 'ResourceNotFoundException':
                click.echo("\nTip: DynamoDB table may not exist. Run setup scripts first.", err=True)
            sys.exit(1)
        
        # Write job metadata to DynamoDB with pending state
        try:
            dynamodb_client.put_job(job, prevent_overwrite=True)
        except ValueError as e:
            click.echo(f"Error: {e}", err=True)
            sys.exit(1)
        except ClientError as e:
            click.echo(f"Error writing job to DynamoDB: {e}", err=True)
            sys.exit(1)
        
        # Send message to SQS Main Queue
        try:
            message_id = sqs_client.send_message(job.to_sqs_message())
        except ValueError as e:
            click.echo(f"Error: {e}", err=True)
            sys.exit(1)
        except ClientError as e:
            click.echo(f"Error sending message to SQS: {e}", err=True)
            sys.exit(1)
        
        # Emit JobsEnqueued metric
        try:
            metrics_client.emit_job_enqueued(job_id=job_id, state='pending')
        except Exception as e:
            # Don't fail the operation if metrics fail
            click.echo(f"Warning: Failed to emit metric: {e}", err=True)
        
        # Log successful enqueue
        cli_logger.info(
            "Job enqueued successfully",
            job_id=job_id,
            command=command,
            message_id=message_id
        )
        
        # Return confirmation with job ID to user
        click.echo(f"✓ Job '{job_id}' enqueued successfully")
        click.echo(f"\nJob Details:")
        click.echo(f"  • Job ID: {job_id}")
        click.echo(f"  • Command: {command}")
        click.echo(f"  • State: pending")
        click.echo(f"  • Max Retries: {max_retries}")
        click.echo(f"\nNext steps:")
        click.echo(f"  • Check status: queuectl list --state pending")
        click.echo(f"  • Monitor progress: queuectl status")
        
    except Exception as e:
        cli_logger.error("Enqueue command failed", error=str(e))
        click.echo(f"Unexpected error: {e}", err=True)
        sys.exit(1)


@cli.command()
def status():
    """Display system status including job counts and worker count.
    
    Shows a summary of:
    - Job counts by state (pending, processing, completed, failed, dead)
    - Number of active worker instances
    
    \b
    Example:
      queuectl status
    """
    # Check credentials before proceeding
    check_credentials_and_region()
    
    cli_logger.info("Status command invoked")
    try:
        # Check environment configuration
        if not DYNAMODB_TABLE:
            click.echo("Error: QUEUECTL_DYNAMODB_TABLE environment variable not set", err=True)
            sys.exit(1)
        
        # Initialize AWS clients
        dynamodb_client = DynamoDBClient(DYNAMODB_TABLE)
        ec2_client = EC2Client()
        
        # Query DynamoDB to count jobs by state
        try:
            job_counts = dynamodb_client.count_jobs_by_state()
        except ValueError as e:
            click.echo(f"Error: {e}", err=True)
            sys.exit(1)
        except ClientError as e:
            click.echo(f"Error querying DynamoDB: {e}", err=True)
            sys.exit(1)
        
        # Query EC2 to count active worker instances
        try:
            workers = ec2_client.list_workers(include_terminated=False)
            active_workers = [w for w in workers if w['state'] in ['pending', 'running']]
            worker_count = len(active_workers)
        except PermissionError as e:
            click.echo(f"Error: {e}", err=True)
            sys.exit(1)
        except ClientError as e:
            click.echo(f"Error querying EC2: {e}", err=True)
            sys.exit(1)
        
        # Format and display summary output (table format)
        click.echo("\n╔═══════════════════════════════════╗")
        click.echo("║   QueueCTL System Status          ║")
        click.echo("╚═══════════════════════════════════╝\n")
        
        click.echo("📊 Job Counts by State:")
        click.echo(f"  ⏳ Pending:    {job_counts.get('pending', 0):>6}")
        click.echo(f"  ⚙️  Processing: {job_counts.get('processing', 0):>6}")
        click.echo(f"  ✓ Completed:  {job_counts.get('completed', 0):>6}")
        click.echo(f"  ✗ Failed:     {job_counts.get('failed', 0):>6}")
        click.echo(f"  ☠️  Dead:       {job_counts.get('dead', 0):>6}")
        
        total_jobs = sum(job_counts.values())
        click.echo(f"  {'─' * 18}")
        click.echo(f"  📈 Total:      {total_jobs:>6}")
        
        click.echo(f"\n🖥️  Active Workers: {worker_count}")
        
        # Add health indicators
        if worker_count == 0 and job_counts.get('pending', 0) > 0:
            click.echo("\n⚠️  Warning: Jobs are pending but no workers are running")
            click.echo("   Start workers with: queuectl worker start --ami-id <ami-id>")
        elif job_counts.get('dead', 0) > 0:
            click.echo(f"\n⚠️  Warning: {job_counts.get('dead', 0)} job(s) in dead letter queue")
            click.echo("   View failed jobs with: queuectl dlq list")
        elif total_jobs == 0:
            click.echo("\n💡 Tip: No jobs in the system. Enqueue a job with:")
            click.echo('   queuectl enqueue \'{"id":"job1","command":"echo hello"}\'')
        
        click.echo()
        
        cli_logger.info(
            "Status retrieved",
            total_jobs=total_jobs,
            worker_count=worker_count,
            job_counts=job_counts
        )
        
    except Exception as e:
        cli_logger.error("Status command failed", error=str(e))
        click.echo(f"Unexpected error: {e}", err=True)
        sys.exit(1)


@cli.command()
@click.option('--state', type=click.Choice(['pending', 'processing', 'completed', 'failed', 'dead']),
              help='Filter jobs by state')
@click.option('--limit', type=int, default=100, help='Maximum number of jobs to display (default: 100)')
def list(state: Optional[str], limit: int):
    """List jobs with optional state filtering.
    
    Displays job details including ID, state, attempts, command, and last update time.
    
    \b
    Examples:
      queuectl list                    # List all jobs (up to 100)
      queuectl list --state pending    # List only pending jobs
      queuectl list --state failed     # List only failed jobs
      queuectl list --limit 50         # List up to 50 jobs
    """
    # Check credentials before proceeding
    check_credentials_and_region()
    
    try:
        # Validate limit parameter
        try:
            InputValidator.validate_limit(limit)
        except ValidationError as e:
            click.echo(f"Error: {e}", err=True)
            sys.exit(1)
        # Check environment configuration
        if not DYNAMODB_TABLE:
            click.echo("Error: QUEUECTL_DYNAMODB_TABLE environment variable not set", err=True)
            sys.exit(1)
        
        # Initialize AWS client
        dynamodb_client = DynamoDBClient(DYNAMODB_TABLE)
        
        # Query DynamoDB using GSI if state provided, otherwise scan
        try:
            if state:
                job_state = JobState(state)
                jobs = dynamodb_client.query_jobs_by_state(job_state, limit=limit)
            else:
                jobs = dynamodb_client.scan_jobs(limit=limit)
        except ValueError as e:
            click.echo(f"Error: {e}", err=True)
            sys.exit(1)
        except ClientError as e:
            click.echo(f"Error querying DynamoDB: {e}", err=True)
            sys.exit(1)
        
        # Display job details (id, command, state, attempts, timestamps)
        if not jobs:
            if state:
                click.echo(f"ℹ️  No jobs found with state: {state}")
                click.echo(f"\n💡 Tip: Try listing all jobs with: queuectl list")
            else:
                click.echo("ℹ️  No jobs found in the system")
                click.echo("\n💡 Tip: Enqueue a job with:")
                click.echo('   queuectl enqueue \'{"id":"job1","command":"echo hello"}\'')
            return
        
        # Format output as table with columns
        click.echo(f"\nFound {len(jobs)} job(s)\n")
        
        # Header
        header = f"{'ID':<20} {'State':<12} {'Attempts':<10} {'Command':<40} {'Updated':<20}"
        click.echo(header)
        click.echo("─" * len(header))
        
        # Rows
        for job in jobs:
            job_id = job.id[:18] + '..' if len(job.id) > 20 else job.id
            command = job.command[:38] + '..' if len(job.command) > 40 else job.command
            updated = job.updated_at.strftime('%Y-%m-%d %H:%M:%S')
            
            row = f"{job_id:<20} {job.state.value:<12} {job.attempts:<10} {command:<40} {updated:<20}"
            click.echo(row)
        
        click.echo()
        
    except Exception as e:
        click.echo(f"Unexpected error: {e}", err=True)
        sys.exit(1)


@cli.group()
def worker():
    """Manage EC2 worker instances.
    
    Workers are EC2 instances that poll the queue and execute jobs.
    Use these commands to start and stop worker capacity.
    """
    pass


@worker.command('start')
@click.option('--count', type=int, default=None, help='Number of workers to start (default from SSM config)')
@click.option('--ami-id', type=str, required=True, help='AMI ID for worker instances')
@click.option('--instance-type', type=str, default='t2.micro', help='EC2 instance type (default: t2.micro)')
@click.option('--iam-role', type=str, default='queuectl-worker-role', help='IAM role name for workers')
@click.option('--key-name', type=str, default=None, help='SSH key pair name (optional)')
@click.option('--security-group-ids', type=str, default=None, help='Comma-separated security group IDs (optional)')
@click.option('--subnet-id', type=str, default=None, help='Subnet ID for VPC placement (optional)')
def worker_start(count: Optional[int], ami_id: str, instance_type: str, iam_role: str, 
                 key_name: Optional[str], security_group_ids: Optional[str], subnet_id: Optional[str]):
    """Start EC2 worker instances.
    
    Launches EC2 instances that will automatically poll the queue and execute jobs.
    Workers run continuously until stopped with 'queuectl worker stop'.
    
    \b
    Required Options:
      --ami-id    - AMI ID with worker code pre-installed
    
    \b
    Examples:
      queuectl worker start --ami-id ami-12345678 --count 3
      queuectl worker start --ami-id ami-12345678 --instance-type t3.small
      queuectl worker start --ami-id ami-12345678 --key-name my-key --subnet-id subnet-xxx
    
    Workers will be tagged with 'Name=queuectl-worker' for easy identification.
    """
    # Check credentials before proceeding
    check_credentials_and_region()
    
    cli_logger.info(
        "Worker start command invoked",
        count=count,
        ami_id=ami_id,
        instance_type=instance_type
    )
    try:
        # Load configuration from SSM to get default worker count if not specified
        try:
            config = QueueConfig.load_from_ssm()
            if count is None:
                count = config.worker_count
                click.echo(f"Using default worker count from config: {count}")
        except Exception as e:
            if count is None:
                click.echo(f"Error: Could not load config from SSM and --count not specified: {e}", err=True)
                sys.exit(1)
            click.echo(f"Warning: Could not load config from SSM: {e}", err=True)
        
        # Validate count
        try:
            InputValidator.validate_worker_count(count)
        except ValidationError as e:
            click.echo(f"Error: {e}", err=True)
            sys.exit(1)
        
        # Validate AMI ID format
        try:
            InputValidator.validate_ami_id(ami_id)
        except ValidationError as e:
            click.echo(f"Error: {e}", err=True)
            sys.exit(1)
        
        # Parse security group IDs if provided
        sg_ids = None
        if security_group_ids:
            sg_ids = [sg.strip() for sg in security_group_ids.split(',')]
        
        # Create User Data script for worker bootstrap
        user_data = f"""#!/bin/bash
set -e

# Update system
yum update -y

# Install Python and dependencies
yum install -y python3 python3-pip git

# Set environment variables
export QUEUECTL_MAIN_QUEUE_URL="{MAIN_QUEUE_URL}"
export QUEUECTL_DLQ_URL="{DLQ_URL}"
export QUEUECTL_DYNAMODB_TABLE="{DYNAMODB_TABLE}"
export AWS_REGION="{AWS_REGION}"

# Clone or copy worker code (placeholder - adjust for your deployment)
cd /opt
# TODO: Replace with actual deployment method (git clone, S3 download, etc.)
# git clone https://github.com/user/queuectl.git
# cd queuectl
# pip3 install -r requirements.txt

# Create systemd service
cat > /etc/systemd/system/queuectl-worker.service <<EOF
[Unit]
Description=QueueCTL Worker
After=network.target

[Service]
Type=simple
User=ec2-user
WorkingDirectory=/opt/queuectl
Environment="QUEUECTL_MAIN_QUEUE_URL={MAIN_QUEUE_URL}"
Environment="QUEUECTL_DLQ_URL={DLQ_URL}"
Environment="QUEUECTL_DYNAMODB_TABLE={DYNAMODB_TABLE}"
Environment="AWS_REGION={AWS_REGION}"
ExecStart=/usr/bin/python3 -m queuectl.worker
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
EOF

# Enable and start service
systemctl daemon-reload
systemctl enable queuectl-worker
systemctl start queuectl-worker
"""
        
        # Initialize EC2 client
        ec2_client = EC2Client()
        
        # Launch EC2 instances with Worker IAM role attached
        with click.progressbar(
            length=count,
            label=f'Launching {count} worker instance(s)',
            show_eta=False
        ) as bar:
            try:
                instance_ids = ec2_client.launch_workers(
                    count=count,
                    ami_id=ami_id,
                    instance_type=instance_type,
                    iam_role_name=iam_role,
                    user_data=user_data,
                    key_name=key_name,
                    security_group_ids=sg_ids,
                    subnet_id=subnet_id
                )
                bar.update(count)
            except ValueError as e:
                click.echo(f"\n✗ Validation Error: {e}", err=True)
                click.echo("\nTip: Check that your AMI ID is valid and in the correct format (ami-xxxxxxxxx)", err=True)
                sys.exit(1)
            except RuntimeError as e:
                click.echo(f"\n✗ Runtime Error: {e}", err=True)
                click.echo("\nTip: Verify that the IAM role exists and has the correct trust policy", err=True)
                sys.exit(1)
            except PermissionError as e:
                click.echo(f"\n✗ Permission Error: {e}", err=True)
                click.echo("\nTip: Ensure your AWS credentials have ec2:RunInstances and iam:PassRole permissions", err=True)
                sys.exit(1)
            except ClientError as e:
                error_code = e.response.get('Error', {}).get('Code', 'Unknown')
                error_msg = e.response.get('Error', {}).get('Message', str(e))
                click.echo(f"\n✗ AWS Error ({error_code}): {error_msg}", err=True)
                
                # Provide specific guidance based on error code
                if error_code == 'InvalidAMIID.NotFound':
                    click.echo("\nTip: The AMI ID doesn't exist in this region. Check the AMI ID and region.", err=True)
                elif error_code == 'UnauthorizedOperation':
                    click.echo("\nTip: Your AWS credentials lack necessary permissions. Check IAM policies.", err=True)
                elif error_code == 'InstanceLimitExceeded':
                    click.echo("\nTip: You've reached your EC2 instance limit. Request a limit increase or terminate unused instances.", err=True)
                else:
                    click.echo("\nTip: Check AWS CloudTrail logs for more details about this error.", err=True)
                sys.exit(1)
        
        click.echo(f"✓ Launched {len(instance_ids)} instance(s):")
        for instance_id in instance_ids:
            click.echo(f"  • {instance_id}")
        
        # Wait for instances to reach running state
        click.echo("\n⏳ Waiting for instances to reach running state...")
        try:
            ec2_client.wait_for_instances_running(instance_ids)
            click.echo("✓ All instances are now running")
        except RuntimeError as e:
            click.echo(f"⚠ Warning: {e}", err=True)
            click.echo("Instances may still be starting. Check AWS console for status.", err=True)
        except ClientError as e:
            click.echo(f"⚠ Warning: Could not verify instance status: {e}", err=True)
        
        # Display instance IDs to user
        click.echo(f"\n✓ Worker instances started successfully!")
        click.echo(f"\nNext steps:")
        click.echo(f"  • Monitor workers: queuectl status")
        click.echo(f"  • View logs: Check CloudWatch Logs group /queuectl/workers")
        click.echo(f"  • Stop workers: queuectl worker stop")
        
        cli_logger.info(
            "Workers started successfully",
            count=len(instance_ids),
            instance_ids=instance_ids
        )
        
    except Exception as e:
        cli_logger.error("Worker start command failed", error=str(e))
        click.echo(f"Unexpected error: {e}", err=True)
        sys.exit(1)


@worker.command('stop')
@click.option('--instance-ids', type=str, default=None, 
              help='Comma-separated instance IDs to stop (default: all workers)')
@click.confirmation_option(prompt='Are you sure you want to stop worker instances?')
def worker_stop(instance_ids: Optional[str]):
    """Stop worker instances.
    
    Terminates worker EC2 instances. Workers will complete their current job
    before shutting down gracefully.
    
    \b
    Examples:
      queuectl worker stop                                    # Stop all workers
      queuectl worker stop --instance-ids i-xxx,i-yyy         # Stop specific workers
    
    Note: This is a destructive operation. You will be prompted for confirmation.
    """
    # Check credentials before proceeding
    check_credentials_and_region()
    
    cli_logger.info("Worker stop command invoked", instance_ids=instance_ids)
    try:
        # Initialize EC2 client
        ec2_client = EC2Client()
        
        # Parse instance IDs if provided
        ids_to_stop = None
        if instance_ids:
            ids_to_stop = [id.strip() for id in instance_ids.split(',')]
            
            # Validate each instance ID format
            for instance_id in ids_to_stop:
                try:
                    InputValidator.validate_instance_id(instance_id)
                except ValidationError as e:
                    click.echo(f"Error: {e}", err=True)
                    sys.exit(1)
            
            click.echo(f"Stopping {len(ids_to_stop)} specified instance(s)...")
        else:
            # Query EC2 for running worker instances by tag
            try:
                workers = ec2_client.list_workers(include_terminated=False)
                active_workers = [w for w in workers if w['state'] in ['pending', 'running', 'stopping', 'stopped']]
                
                if not active_workers:
                    click.echo("No active worker instances found")
                    return
                
                ids_to_stop = [w['instance_id'] for w in active_workers]
                click.echo(f"Found {len(ids_to_stop)} active worker instance(s)")
            except PermissionError as e:
                click.echo(f"Error: {e}", err=True)
                sys.exit(1)
            except ClientError as e:
                click.echo(f"Error querying workers: {e}", err=True)
                sys.exit(1)
        
        # Send termination signal to all workers
        try:
            terminated_ids = ec2_client.terminate_workers(ids_to_stop)
        except ValueError as e:
            click.echo(f"Error: {e}", err=True)
            sys.exit(1)
        except PermissionError as e:
            click.echo(f"Error: {e}", err=True)
            sys.exit(1)
        except ClientError as e:
            click.echo(f"Error terminating instances: {e}", err=True)
            sys.exit(1)
        
        # Display confirmation message
        if terminated_ids:
            click.echo(f"\n✓ Successfully initiated termination of {len(terminated_ids)} instance(s):")
            for instance_id in terminated_ids:
                click.echo(f"  • {instance_id}")
            click.echo("\n⏳ Workers will complete their current jobs before shutting down.")
            click.echo("\n💡 Tip: Monitor termination with: aws ec2 describe-instances --instance-ids " + " ".join(terminated_ids))
            cli_logger.info(
                "Workers stopped successfully",
                count=len(terminated_ids),
                instance_ids=terminated_ids
            )
        else:
            click.echo("ℹ️  No instances were terminated")
        
    except Exception as e:
        cli_logger.error("Worker stop command failed", error=str(e))
        click.echo(f"Unexpected error: {e}", err=True)
        sys.exit(1)


@cli.group()
def dlq():
    """Manage dead letter queue operations.
    
    The dead letter queue (DLQ) contains jobs that have failed after
    exceeding the maximum retry attempts. Use these commands to view
    and retry failed jobs.
    """
    pass


@dlq.command('list')
def dlq_list():
    """List jobs in the dead letter queue.
    
    Shows jobs that have failed after exceeding maximum retry attempts.
    These jobs require manual intervention to retry or investigate.
    
    \b
    Example:
      queuectl dlq list
    """
    # Check credentials before proceeding
    check_credentials_and_region()
    
    try:
        # Check environment configuration
        if not DLQ_URL:
            click.echo("Error: QUEUECTL_DLQ_URL environment variable not set", err=True)
            sys.exit(1)
        
        # Initialize AWS client
        sqs_client = SQSClient(DLQ_URL)
        
        # Receive messages from DLQ without deleting
        try:
            messages = sqs_client.receive_messages(max_messages=10, wait_time_seconds=1)
        except ValueError as e:
            click.echo(f"Error: {e}", err=True)
            sys.exit(1)
        except ClientError as e:
            click.echo(f"Error receiving messages from DLQ: {e}", err=True)
            sys.exit(1)
        
        # Parse job information from messages
        if not messages:
            click.echo("No jobs in dead letter queue")
            return
        
        click.echo(f"\nFound {len(messages)} job(s) in DLQ\n")
        
        # Header
        header = f"{'Job ID':<20} {'Command':<50} {'Receive Count':<15}"
        click.echo(header)
        click.echo("─" * len(header))
        
        # Display job IDs and failure details
        for message in messages:
            try:
                body = json.loads(message['Body'])
                job_id = body.get('id', 'unknown')
                command = body.get('command', 'unknown')
                
                # Truncate long values
                job_id_display = job_id[:18] + '..' if len(job_id) > 20 else job_id
                command_display = command[:48] + '..' if len(command) > 50 else command
                
                # Get receive count from attributes
                receive_count = message.get('Attributes', {}).get('ApproximateReceiveCount', 'N/A')
                
                row = f"{job_id_display:<20} {command_display:<50} {receive_count:<15}"
                click.echo(row)
            except (json.JSONDecodeError, KeyError) as e:
                click.echo(f"Warning: Could not parse message: {e}", err=True)
        
        click.echo()
        
    except Exception as e:
        click.echo(f"Unexpected error: {e}", err=True)
        sys.exit(1)


@dlq.command('retry')
@click.argument('job_id', type=str)
def dlq_retry(job_id: str):
    """Retry a job from the dead letter queue.
    
    Moves a failed job back to the main queue for reprocessing.
    The job's attempt counter will be reset to 0.
    
    \b
    Arguments:
      JOB_ID    - Unique identifier of the job to retry
    
    \b
    Examples:
      queuectl dlq retry job1
      queuectl dlq retry backup-db-20231109
    """
    # Check credentials before proceeding
    check_credentials_and_region()
    
    try:
        # Validate job ID format
        try:
            InputValidator.validate_job_id(job_id)
        except ValidationError as e:
            click.echo(f"Error: {e}", err=True)
            sys.exit(1)
        # Check environment configuration
        if not DLQ_URL:
            click.echo("Error: QUEUECTL_DLQ_URL environment variable not set", err=True)
            sys.exit(1)
        
        if not MAIN_QUEUE_URL:
            click.echo("Error: QUEUECTL_MAIN_QUEUE_URL environment variable not set", err=True)
            sys.exit(1)
        
        if not DYNAMODB_TABLE:
            click.echo("Error: QUEUECTL_DYNAMODB_TABLE environment variable not set", err=True)
            sys.exit(1)
        
        # Initialize AWS clients
        dlq_client = SQSClient(DLQ_URL)
        main_queue_client = SQSClient(MAIN_QUEUE_URL)
        dynamodb_client = DynamoDBClient(DYNAMODB_TABLE)
        
        # Find message in DLQ matching job ID
        try:
            messages = dlq_client.receive_messages(max_messages=10, wait_time_seconds=1)
        except ValueError as e:
            click.echo(f"Error: {e}", err=True)
            sys.exit(1)
        except ClientError as e:
            click.echo(f"Error receiving messages from DLQ: {e}", err=True)
            sys.exit(1)
        
        # Search for matching job ID
        target_message = None
        target_receipt_handle = None
        
        for message in messages:
            try:
                body = json.loads(message['Body'])
                if body.get('id') == job_id:
                    target_message = body
                    target_receipt_handle = message['ReceiptHandle']
                    break
            except (json.JSONDecodeError, KeyError):
                continue
        
        if not target_message:
            click.echo(f"✗ Job '{job_id}' not found in DLQ", err=True)
            click.echo("\nTip: List all jobs in DLQ with: queuectl dlq list", err=True)
            click.echo("     Make sure the job ID matches exactly", err=True)
            sys.exit(1)
        
        # Send message back to Main Queue
        try:
            message_id = main_queue_client.send_message(target_message)
        except ValueError as e:
            click.echo(f"Error: {e}", err=True)
            sys.exit(1)
        except ClientError as e:
            click.echo(f"Error sending message to Main Queue: {e}", err=True)
            sys.exit(1)
        
        # Delete message from DLQ
        try:
            dlq_client.delete_message(target_receipt_handle)
        except ValueError as e:
            click.echo(f"Error: {e}", err=True)
            sys.exit(1)
        except ClientError as e:
            click.echo(f"Error deleting message from DLQ: {e}", err=True)
            sys.exit(1)
        
        # Reset attempts to 0 in DynamoDB and update job state to pending
        try:
            success = dynamodb_client.update_job_state(
                job_id=job_id,
                state=JobState.PENDING,
                attempts=0,
                error=None,  # Clear previous error
                expected_state=JobState.DEAD  # Only retry if job is in DEAD state
            )
            
            if not success:
                click.echo(f"Warning: Job '{job_id}' state could not be updated (may not be in DEAD state)", err=True)
                # Continue anyway since we already moved the message
        except ValueError as e:
            click.echo(f"Error: {e}", err=True)
            sys.exit(1)
        except ClientError as e:
            click.echo(f"Error updating job in DynamoDB: {e}", err=True)
            sys.exit(1)
        
        click.echo(f"✓ Job '{job_id}' moved from DLQ to Main Queue for retry")
        click.echo(f"\nRetry Details:")
        click.echo(f"  • Message ID: {message_id}")
        click.echo(f"  • Attempts: Reset to 0")
        click.echo(f"  • State: pending")
        click.echo(f"\n💡 Next steps:")
        click.echo(f"  • Monitor job: queuectl list --state pending")
        click.echo(f"  • Check logs: CloudWatch Logs /queuectl/jobs/{job_id}")
        
    except Exception as e:
        click.echo(f"Unexpected error: {e}", err=True)
        sys.exit(1)


@cli.group()
def config():
    """Manage system configuration parameters.
    
    Configuration parameters are stored in AWS Systems Manager Parameter Store
    and control system behavior such as retry limits, backoff timing, and
    worker settings.
    """
    pass


@config.command('set')
@click.argument('parameter_name', type=str)
@click.argument('value', type=str)
def config_set(parameter_name: str, value: str):
    """Set a configuration parameter.
    
    Updates a system configuration parameter in AWS Systems Manager Parameter Store.
    Changes take effect immediately for new operations.
    
    \b
    Arguments:
      PARAMETER_NAME    - Name of the parameter to set
      VALUE             - Value to set (must be a positive integer)
    
    \b
    Allowed Parameters:
      max_retries         - Maximum retry attempts before DLQ (default: 3)
      backoff_base        - Base for exponential backoff calculation (default: 2)
      poll_interval       - Seconds between queue polls (default: 5)
      worker_count        - Default number of workers to launch (default: 3)
      visibility_timeout  - SQS visibility timeout in seconds (default: 300)
      max_runtime         - Maximum job execution time in seconds (default: 3600)
    
    \b
    Examples:
      queuectl config set max_retries 5
      queuectl config set backoff_base 3
      queuectl config set worker_count 10
    """
    # Check credentials before proceeding
    check_credentials_and_region()
    
    try:
        # Validate configuration parameter name and value
        try:
            InputValidator.validate_config_parameter(parameter_name, value)
        except ValidationError as e:
            click.echo(f"Error: {e}", err=True)
            sys.exit(1)
        
        # Initialize SSM client
        ssm_client = SSMClient()
        
        # Write parameter to SSM Parameter Store
        try:
            ssm_client.put_parameter(parameter_name, value)
        except ValueError as e:
            click.echo(f"Error: {e}", err=True)
            sys.exit(1)
        except ClientError as e:
            click.echo(f"Error writing parameter to SSM: {e}", err=True)
            sys.exit(1)
        
        # Display confirmation message
        click.echo(f"✓ Configuration parameter '{parameter_name}' set to '{value}'")
        click.echo(f"\n💡 Note: Changes take effect immediately for new operations")
        click.echo(f"   Workers will pick up the new value on their next config refresh (5 minutes)")
        
    except Exception as e:
        click.echo(f"Unexpected error: {e}", err=True)
        sys.exit(1)


@config.command('get')
@click.argument('parameter_name', type=str)
def config_get(parameter_name: str):
    """Get a configuration parameter value.
    
    Retrieves the current value of a system configuration parameter from
    AWS Systems Manager Parameter Store.
    
    \b
    Arguments:
      PARAMETER_NAME    - Name of the parameter to retrieve
    
    \b
    Allowed Parameters:
      max_retries, backoff_base, poll_interval, worker_count,
      visibility_timeout, max_runtime
    
    \b
    Examples:
      queuectl config get max_retries
      queuectl config get worker_count
    """
    # Check credentials before proceeding
    check_credentials_and_region()
    
    try:
        # Validate parameter name
        if parameter_name not in InputValidator.ALLOWED_CONFIG_PARAMS:
            click.echo(
                f"Error: Invalid parameter name '{parameter_name}'. "
                f"Allowed parameters: {', '.join(sorted(InputValidator.ALLOWED_CONFIG_PARAMS))}",
                err=True
            )
            sys.exit(1)
        
        # Initialize SSM client
        ssm_client = SSMClient()
        
        # Retrieve value from SSM Parameter Store
        try:
            value = ssm_client.get_parameter(parameter_name)
        except ValueError as e:
            click.echo(f"Error: {e}", err=True)
            sys.exit(1)
        except ClientError as e:
            click.echo(f"Error retrieving parameter from SSM: {e}", err=True)
            sys.exit(1)
        
        # Display parameter value to user
        click.echo(f"{parameter_name}: {value}")
        
    except Exception as e:
        click.echo(f"Unexpected error: {e}", err=True)
        sys.exit(1)


if __name__ == '__main__':
    cli()
