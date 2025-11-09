# QueueCTL - Distributed Job Queue System

**Cloud Computing Course Project - Fall 2024**

A job queue system built on AWS that processes shell commands with automatic retries and failure handling. This was my first time building a distributed system!

## 🎥 Demo Video

**Watch the full demo:** [QueueCTL Demo Video](https://drive.google.com/file/d/149gQnmh6RLEAgE7HPGR6L2ezhs5ibnIo/view?usp=sharing)

## What This Project Does

Submit jobs (shell commands) → They get queued → Workers execute them → Results tracked

If a job fails, it automatically retries with increasing delays. After too many failures, it goes to a "dead letter queue" for manual review.

## Why I Built This

- Learn AWS services hands-on (SQS, DynamoDB, EC2, IAM)
- Understand distributed systems concepts
- Practice Python and CLI development
- Implement real-world patterns (retry logic, error handling)

## How It Works

```
User → CLI Tool → SQS Queue → Worker Processes → Execute Commands
                      ↓              ↓
                  DynamoDB      CloudWatch Logs
                  (job state)   (execution logs)
```

## Setup Instructions

### 1. Install Python Dependencies

```bash
python -m venv venv
venv\Scripts\activate  


pip install -r requirements.txt
pip install -e .
```

### 2. Configure AWS Credentials

```bash
aws configure
```

Enter your AWS access key, secret key, and region (I used us-east-1).

### 3. Create AWS Resources

```bash
python scripts/setup_all.py
```

This creates:
- 2 SQS queues (main queue + dead letter queue)
- 1 DynamoDB table (for tracking jobs)
- IAM role (for worker permissions)
- SSM parameters (for configuration)

Takes about 2-3 minutes to complete.

### 4. Set Environment Variables

**Windows:**
```cmd
set_env.cmd
```

**Or manually:**
```cmd
set QUEUECTL_MAIN_QUEUE_URL=https://sqs.us-east-1.amazonaws.com/YOUR_ACCOUNT/queuectl-main
set QUEUECTL_DLQ_URL=https://sqs.us-east-1.amazonaws.com/YOUR_ACCOUNT/queuectl-dlq
set QUEUECTL_DYNAMODB_TABLE=queuectl-jobs
set AWS_REGION=us-east-1
```

## Usage Examples

### Submit a Job

```cmd
queuectl enqueue "{\"id\":\"job1\",\"command\":\"echo Hello World\"}"
```

### Check System Status

```cmd
queuectl status
```

Shows:
- How many jobs are pending/processing/completed/failed
- Number of active workers

### List All Jobs

```cmd
queuectl list
queuectl list --state pending
queuectl list --state completed
```

### Run a Worker (for testing)

Open a second terminal:
```cmd
start_worker.cmd
```

The worker will:
- Poll the queue for jobs
- Execute commands
- Update job status
- Retry failures automatically

### Check Failed Jobs

```cmd
queuectl dlq list
queuectl dlq retry job-id
```

### Change Configuration

```cmd
queuectl config get max_retries
queuectl config set max_retries 5
```

## Project Structure

```
queuectl/
├── queuectl/           # Main code
│   ├── aws/           # AWS API wrappers (SQS, DynamoDB, EC2)
│   ├── cli/           # Command-line interface
│   ├── models/        # Data models (Job, Config)
│   ├── worker/        # Worker that processes jobs
│   ├── retry.py       # Retry logic with exponential backoff
│   ├── validation.py  # Input validation
│   └── logging_utils.py  # Structured logging
├── scripts/           # AWS setup scripts
├── tests/             # Unit tests
├── docs/              # Documentation
├── set_env.cmd        # Helper to set environment variables
├── start_worker.cmd   # Helper to start worker
└── cleanup_demo.cmd   # Helper to clean up for demos
```

## Key Features I Implemented

### 1. Automatic Retry with Exponential Backoff
- Job fails → wait 2 seconds → retry
- Fails again → wait 4 seconds → retry
- Fails again → wait 8 seconds → retry
- Still fails → move to dead letter queue

### 2. State Machine
Every job goes through states:
```
pending → processing → completed (success!)
                    → failed → dead (after max retries)
```

### 3. Dead Letter Queue (DLQ)
Failed jobs don't disappear - they go to a special queue where I can:
- See what went wrong
- Manually retry them
- Debug the issue

### 4. Configuration Management
System settings stored in AWS SSM Parameter Store:
- max_retries (default: 3)
- backoff_base (default: 2)
- poll_interval (default: 5 seconds)
- visibility_timeout (default: 300 seconds)

Can change these without redeploying!

### 5. Monitoring
- All job execution logged to CloudWatch
- Can see exactly what happened with each job
- Metrics for job counts, execution time, etc.

## What I Learned

### AWS Services
- **SQS**: Message queuing, visibility timeouts, dead letter queues
- **DynamoDB**: NoSQL database, conditional updates, GSI indexes
- **EC2**: Launching instances, IAM roles, user data scripts
- **IAM**: Roles, policies, least privilege principle
- **SSM**: Parameter Store for configuration
- **CloudWatch**: Logs and metrics

### Distributed Systems Concepts
- Handling concurrent workers
- Dealing with failures and retries
- State management across services
- Idempotency (preventing duplicate processing)
- Graceful shutdown

### Python Development
- CLI development with Click library
- AWS SDK (boto3)
- Structured logging
- Error handling and validation
- Testing with pytest

## Challenges I Faced

### 1. SQS Visibility Timeout
**Problem:** Jobs were being processed twice by different workers.

**Solution:** Learned about visibility timeout - when a worker picks up a message, it's hidden from other workers for a set time. Had to tune this based on job execution time.

### 2. DynamoDB Conditional Updates
**Problem:** Race conditions when multiple workers tried to update the same job.

**Solution:** Used conditional updates with expected state checks. Only update if job is in the expected state.

### 3. Worker Graceful Shutdown
**Problem:** When stopping workers, jobs were getting interrupted mid-execution.

**Solution:** Implemented signal handlers (SIGTERM, SIGINT) to let workers finish their current job before shutting down.

### 4. Error Messages
**Problem:** CLI errors were confusing.

**Solution:** Added helpful error messages with tips on how to fix issues. Used emojis and colors to make output more readable.

### 5. PowerShell JSON Escaping
**Problem:** JSON strings in PowerShell were a nightmare to escape.

**Solution:** Created helper scripts and documented the correct escaping. Also added support for reading JSON from files.

## Testing

```bash
pytest tests/
```

Tests cover:
- Job state transitions
- Retry logic
- Input validation
- AWS client wrappers
- CLI commands

## Demo

For a quick demo, see `DEMO_QUICK_START.md`.

## Cleanup

**To clear jobs but keep infrastructure:**
```cmd
cleanup_demo.cmd
```

**To delete everything:**
```cmd
delete_all_resources.cmd
```

## Future Improvements

If I had more time, I would add:
- [ ] Job priorities (high priority jobs processed first)
- [ ] Job dependencies (job B waits for job A to complete)
- [ ] Web dashboard for monitoring
- [ ] Support for longer-running jobs (hours/days)
- [ ] Job scheduling (run at specific times)
- [ ] Job output capture (save command output)

## Cost

Running this project costs very little:
- SQS: First 1M requests/month free
- DynamoDB: On-demand pricing, pennies for testing
- EC2: Only when workers are running (~$0.01/hour for t2.micro)
- CloudWatch: Minimal for small-scale testing

**Tip:** Remember to stop workers when not using them!

## References

Resources I used while building this:
- [AWS SQS Documentation](https://docs.aws.amazon.com/sqs/)
- [AWS DynamoDB Documentation](https://docs.aws.amazon.com/dynamodb/)
- [Boto3 Documentation](https://boto3.amazonaws.com/v1/documentation/api/latest/index.html)
- [Click Documentation](https://click.palletsprojects.com/)
- Various Stack Overflow threads (too many to count!)



