# QueueCTL Architecture Documentation

## Table of Contents

1. [System Overview](#system-overview)
2. [Architecture Diagram](#architecture-diagram)
3. [Component Details](#component-details)
4. [Data Flow](#data-flow)
5. [AWS Resources](#aws-resources)
6. [Scaling Considerations](#scaling-considerations)
7. [Operational Considerations](#operational-considerations)
8. [Cost Analysis](#cost-analysis)

## System Overview

QueueCTL is a distributed job queue system built on AWS managed services. It follows a producer-consumer pattern where:

- **Producers**: Users submit jobs via the CLI
- **Queue**: Amazon SQS stores pending jobs
- **Consumers**: EC2 workers poll and execute jobs
- **State Store**: DynamoDB maintains job metadata and state
- **Configuration**: SSM Parameter Store provides dynamic configuration
- **Monitoring**: CloudWatch captures logs and metrics

### Design Principles

1. **Reliability**: At-least-once delivery semantics ensure no job is lost
2. **Scalability**: Horizontal scaling via multiple workers
3. **Observability**: Comprehensive logging and metrics
4. **Configurability**: Dynamic configuration without code changes
5. **Fault Tolerance**: Automatic retries with exponential backoff
6. **Security**: IAM-based access control and encryption

## Architecture Diagram

### High-Level Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                         User Layer                              │
│                                                                 │
│  ┌──────────────┐                                              │
│  │   User       │                                              │
│  └──────┬───────┘                                              │
│         │ CLI Commands                                         │
└─────────┼──────────────────────────────────────────────────────┘
          │
          ▼
┌─────────────────────────────────────────────────────────────────┐
│                      Application Layer                          │
│                                                                 │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │              QueueCTL CLI (Python + boto3)               │  │
│  │                                                          │  │
│  │  ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌──────────┐  │  │
│  │  │ Enqueue  │ │  Query   │ │  Config  │ │  Worker  │  │  │
│  │  │ Commands │ │ Commands │ │ Commands │ │   Mgmt   │  │  │
│  │  └──────────┘ └──────────┘ └──────────┘ └──────────┘  │  │
│  └──────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────┘
          │
          ▼
┌─────────────────────────────────────────────────────────────────┐
│                      AWS Services Layer                         │
│                                                                 │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐         │
│  │  SQS Main    │  │  DynamoDB    │  │  SSM Param   │         │
│  │  Queue       │  │  Job Store   │  │  Store       │         │
│  └──────┬───────┘  └──────┬───────┘  └──────┬───────┘         │
│         │                 │                 │                  │
│         │                 │                 │                  │
│  ┌──────┴───────┐  ┌──────┴───────┐  ┌──────┴───────┐         │
│  │  SQS Dead    │  │  CloudWatch  │  │  EC2 API     │         │
│  │  Letter Queue│  │  Logs/Metrics│  │              │         │
│  └──────────────┘  └──────────────┘  └──────┬───────┘         │
└─────────────────────────────────────────────┼──────────────────┘
                                              │
                                              ▼
┌─────────────────────────────────────────────────────────────────┐
│                      Worker Layer                               │
│                                                                 │
│  ┌──────────────────┐  ┌──────────────────┐  ┌──────────────┐ │
│  │  EC2 Worker 1    │  │  EC2 Worker 2    │  │  EC2 Worker N│ │
│  │                  │  │                  │  │              │ │
│  │  ┌────────────┐  │  │  ┌────────────┐  │  │  ┌────────┐ │ │
│  │  │ Poll SQS   │  │  │  │ Poll SQS   │  │  │  │Poll SQS│ │ │
│  │  └────────────┘  │  │  └────────────┘  │  │  └────────┘ │ │
│  │  ┌────────────┐  │  │  ┌────────────┐  │  │  ┌────────┐ │ │
│  │  │Execute Job │  │  │  │Execute Job │  │  │  │Execute │ │ │
│  │  └────────────┘  │  │  └────────────┘  │  │  └────────┘ │ │
│  │  ┌────────────┐  │  │  ┌────────────┐  │  │  ┌────────┐ │ │
│  │  │Update State│  │  │  │Update State│  │  │  │Update  │ │ │
│  │  └────────────┘  │  │  └────────────┘  │  │  └────────┘ │ │
│  └──────────────────┘  └──────────────────┘  └──────────────┘ │
└─────────────────────────────────────────────────────────────────┘
```

### Component Interaction Diagram

```
┌──────┐                                                    ┌──────────┐
│ User │                                                    │ Worker   │
└───┬──┘                                                    └────┬─────┘
    │                                                            │
    │ 1. enqueue job                                             │
    ├──────────────────────────────────────┐                    │
    │                                      │                    │
    ▼                                      ▼                    │
┌────────┐                            ┌──────────┐             │
│  CLI   │                            │DynamoDB  │             │
└───┬────┘                            │(check ID)│             │
    │                                 └──────────┘             │
    │ 2. write job metadata                                    │
    ├──────────────────────────────────────────►               │
    │                                 ┌──────────┐             │
    │                                 │DynamoDB  │             │
    │                                 │(pending) │             │
    │                                 └──────────┘             │
    │ 3. send message                                          │
    ├──────────────────────────────────────────►               │
    │                                 ┌──────────┐             │
    │                                 │   SQS    │             │
    │                                 │  Main    │             │
    │                                 └────┬─────┘             │
    │                                      │                   │
    │                                      │ 4. poll           │
    │                                      │◄──────────────────┤
    │                                      │                   │
    │                                      │ 5. receive msg    │
    │                                      ├──────────────────►│
    │                                      │                   │
    │                                 ┌────┴─────┐             │
    │                                 │DynamoDB  │             │
    │                                 │(process) │◄────────────┤
    │                                 └──────────┘ 6. update   │
    │                                                           │
    │                                                           │ 7. execute
    │                                                           │    command
    │                                 ┌──────────┐             │
    │                                 │CloudWatch│◄────────────┤
    │                                 │  Logs    │ 8. send logs│
    │                                 └──────────┘             │
    │                                                           │
    │                                 ┌──────────┐             │
    │                                 │DynamoDB  │◄────────────┤
    │                                 │(complete)│ 9. update   │
    │                                 └──────────┘             │
    │                                                           │
    │                                 ┌──────────┐             │
    │                                 │   SQS    │◄────────────┤
    │                                 │  Main    │ 10. delete  │
    │                                 └──────────┘             │
```

## Component Details

### 1. QueueCTL CLI

**Purpose**: User interface for interacting with the job queue system

**Technology**: Python 3.9+, boto3, Click

**Key Responsibilities**:
- Parse and validate user commands
- Interact with AWS services via boto3 SDK
- Format and display output
- Handle errors gracefully

**Commands**:
- `enqueue` - Submit jobs to the queue
- `status` - View system status
- `list` - List jobs with optional filtering
- `worker start/stop` - Manage EC2 workers
- `dlq list/retry` - Manage dead letter queue
- `config get/set` - Manage configuration

**AWS Clients Used**:
- SQS Client (send/receive messages)
- DynamoDB Client (query/update job state)
- EC2 Client (launch/terminate instances)
- SSM Client (get/set parameters)

### 2. EC2 Workers

**Purpose**: Execute jobs from the queue

**Technology**: Python 3.9+, boto3, systemd

**Key Responsibilities**:
- Poll SQS for pending jobs
- Execute job commands using subprocess
- Update job state in DynamoDB
- Implement retry logic with exponential backoff
- Send logs to CloudWatch
- Handle graceful shutdown

**Lifecycle**:
1. **Initialization**: Load configuration from SSM
2. **Polling Loop**: Continuously poll SQS with long polling
3. **Job Execution**: Execute commands and capture output
4. **State Management**: Update DynamoDB with job status
5. **Shutdown**: Complete current job before terminating

**Bootstrap Process**:
- User Data script installs Python and dependencies
- Clones/copies worker code to `/opt/queuectl`
- Creates systemd service for auto-restart
- Starts worker service automatically

### 3. Amazon SQS

**Purpose**: Message queue for job distribution

**Queues**:

**Main Queue (queuectl-main)**:
- Stores pending jobs awaiting execution
- Long polling enabled (20 seconds)
- Visibility timeout: 300 seconds (configurable)
- Message retention: 14 days
- Server-side encryption enabled
- Redrive policy configured to DLQ

**Dead Letter Queue (queuectl-dlq)**:
- Stores jobs that exceeded max retry attempts
- No redrive policy (terminal queue)
- Same retention and encryption as main queue

**Message Format**:
```json
{
  "id": "unique-job-id",
  "command": "command to execute",
  "created_at": "2025-11-09T10:30:00Z"
}
```

### 4. DynamoDB

**Purpose**: Persistent storage for job metadata and state

**Table**: queuectl-jobs

**Schema**:
- **Partition Key**: `id` (String) - Unique job identifier
- **Attributes**:
  - `state` (String) - Job state (pending, processing, completed, failed, dead)
  - `command` (String) - Command to execute
  - `attempts` (Number) - Execution attempt count
  - `max_retries` (Number) - Maximum retry attempts
  - `created_at` (String) - ISO 8601 timestamp
  - `updated_at` (String) - ISO 8601 timestamp
  - `output` (String) - Captured stdout/stderr (optional)
  - `error` (String) - Error message (optional)

**Global Secondary Index**:
- **Name**: state-updated_at-index
- **Partition Key**: state
- **Sort Key**: updated_at
- **Purpose**: Enable efficient queries by state

**Capacity Mode**: On-demand (pay per request)

**Consistency**: Strongly consistent reads for status queries

### 5. SSM Parameter Store

**Purpose**: Dynamic configuration management

**Parameters**:
- `/queuectl/max_retries` - Maximum retry attempts (default: 3)
- `/queuectl/backoff_base` - Exponential backoff base (default: 2)
- `/queuectl/poll_interval` - Polling interval in seconds (default: 5)
- `/queuectl/worker_count` - Default worker count (default: 3)
- `/queuectl/visibility_timeout` - SQS visibility timeout (default: 300)
- `/queuectl/max_runtime` - Max job execution time (default: 3600)

**Access Pattern**:
- Workers fetch parameters on startup
- Parameters cached for 5 minutes
- CLI reads/writes parameters on demand

### 6. CloudWatch

**Purpose**: Logging and monitoring

**Log Groups**:
- `/queuectl/workers` - Worker process logs
- `/queuectl/jobs/{job_id}` - Individual job execution logs

**Custom Metrics** (Namespace: QueueCTL):
- `JobsEnqueued` - Jobs added to queue
- `JobsCompleted` - Successfully completed jobs
- `JobsFailed` - Failed jobs
- `JobExecutionTime` - Job duration in milliseconds
- `WorkerCount` - Active worker count

**Dimensions**:
- `State` - Job state
- `WorkerId` - EC2 instance ID

### 7. IAM Roles

**Worker Role (queuectl-worker-role)**:
- Attached to EC2 instances
- Permissions: SQS, DynamoDB, SSM, CloudWatch Logs
- Trust policy: EC2 service

**CLI User/Role**:
- Used by CLI commands
- Permissions: SQS, DynamoDB, EC2, SSM, IAM PassRole
- Trust policy: User or federated identity

## Data Flow

### Job Enqueue Flow

```
1. User runs: queuectl enqueue '{"id":"job1","command":"sleep 2"}'
   ↓
2. CLI validates input (job ID format, command not empty)
   ↓
3. CLI checks DynamoDB for duplicate job ID
   ↓
4. If unique, CLI writes job metadata to DynamoDB
   - state: pending
   - attempts: 0
   - created_at: current timestamp
   ↓
5. CLI sends message to SQS Main Queue
   ↓
6. CLI returns success message to user
```

### Job Execution Flow

```
1. Worker polls SQS Main Queue (long polling, 20s wait)
   ↓
2. SQS returns message (if available)
   - Message becomes invisible to other workers (visibility timeout)
   ↓
3. Worker updates DynamoDB: state = processing
   ↓
4. Worker executes command using subprocess
   - Captures stdout/stderr
   - Sets timeout based on max_runtime config
   ↓
5a. SUCCESS PATH:
    - Worker updates DynamoDB: state = completed, output = stdout
    - Worker deletes message from SQS
    - Worker sends logs to CloudWatch
    - Worker emits JobsCompleted metric
    ↓
5b. FAILURE PATH:
    - Worker increments attempts in DynamoDB
    - Worker checks if attempts < max_retries
    - If yes: Calculate backoff delay, set message visibility timeout
    - If no: Update state = dead, let SQS move to DLQ
    - Worker sends error logs to CloudWatch
    - Worker emits JobsFailed metric
```

### Retry Flow

```
1. Job fails, attempts = 1, max_retries = 3
   ↓
2. Worker calculates delay: backoff_base ^ attempts = 2^1 = 2 seconds
   ↓
3. Worker sets SQS message visibility timeout to 2 seconds
   ↓
4. Message becomes invisible for 2 seconds
   ↓
5. After 2 seconds, message becomes visible again
   ↓
6. Worker (same or different) polls and receives message
   ↓
7. Repeat execution flow
   ↓
8. If attempts reach max_retries:
   - SQS automatically moves message to DLQ (via redrive policy)
   - Worker updates DynamoDB: state = dead
```

### DLQ Recovery Flow

```
1. User runs: queuectl dlq list
   ↓
2. CLI receives messages from DLQ (without deleting)
   ↓
3. CLI displays job IDs and details
   ↓
4. User runs: queuectl dlq retry job1
   ↓
5. CLI finds message in DLQ matching job1
   ↓
6. CLI deletes message from DLQ
   ↓
7. CLI sends message back to Main Queue
   ↓
8. CLI updates DynamoDB:
   - state = pending
   - attempts = 0
   ↓
9. Job will be picked up by workers again
```

## AWS Resources

### Required Resources

| Resource | Name/ID | Purpose | Estimated Cost |
|----------|---------|---------|----------------|
| SQS Queue | queuectl-main | Main job queue | $0.40/million requests |
| SQS Queue | queuectl-dlq | Dead letter queue | $0.40/million requests |
| DynamoDB Table | queuectl-jobs | Job state storage | $1.25/million writes |
| IAM Role | queuectl-worker-role | Worker permissions | Free |
| SSM Parameters | /queuectl/* | Configuration | Free (standard tier) |
| CloudWatch Logs | /queuectl/* | Logging | $0.50/GB ingested |
| EC2 Instances | Tagged: queuectl-worker | Job execution | Varies by type |

### Resource Provisioning

All resources are created by the setup script:

```bash
python scripts/setup_all.py
```

Individual setup scripts:
- `setup_sqs.py` - Creates SQS queues with redrive policy
- `setup_dynamodb.py` - Creates DynamoDB table with GSI
- `setup_iam.py` - Creates IAM roles and policies
- `setup_ssm.py` - Initializes SSM parameters

### Resource Dependencies

```
IAM Role (queuectl-worker-role)
  ↓
EC2 Instances (require role for permissions)
  ↓
SQS, DynamoDB, SSM, CloudWatch (accessed by workers)

DLQ (queuectl-dlq)
  ↓
Main Queue (queuectl-main) - redrive policy references DLQ
```

## Scaling Considerations

### Horizontal Scaling

**Workers**:
- Add more workers to increase throughput
- Each worker processes jobs independently
- SQS ensures no duplicate processing (via visibility timeout)
- Linear scaling up to SQS limits (120,000 in-flight messages)

**Scaling Strategy**:
```bash
# Manual scaling
queuectl worker start --count 10

# Auto-scaling (future enhancement)
# CloudWatch Alarm → Lambda → Launch workers
```

**Scaling Limits**:
- SQS: 120,000 in-flight messages per queue
- DynamoDB: Unlimited with on-demand capacity
- EC2: Account limits (default: 20 instances per region)

### Vertical Scaling

**Worker Instance Types**:
- CPU-intensive jobs: Compute-optimized (c5, c6i)
- Memory-intensive jobs: Memory-optimized (r5, r6i)
- General purpose: t3, t3a (burstable, cost-effective)

**Configuration Tuning**:
- Increase `max_runtime` for long-running jobs
- Increase `visibility_timeout` to match job duration
- Adjust `poll_interval` to balance latency vs API costs

### Performance Optimization

**SQS**:
- Use long polling (20s) to reduce empty receives
- Batch operations where possible (future enhancement)
- Use FIFO queues for ordering (if needed)

**DynamoDB**:
- Use on-demand capacity for variable workloads
- Use provisioned capacity with auto-scaling for predictable loads
- Optimize queries using GSI (state-updated_at-index)

**Workers**:
- Use Spot Instances for cost savings (handle interruptions)
- Pre-warm workers with dependencies
- Use container-based workers (ECS Fargate) for faster startup

## Operational Considerations

### High Availability

**Multi-AZ Deployment**:
- SQS and DynamoDB are multi-AZ by default
- Deploy workers across multiple AZs
- Use Auto Scaling Groups for automatic recovery

**Failure Scenarios**:

| Failure | Impact | Recovery |
|---------|--------|----------|
| Worker crash | Job becomes visible after timeout | Automatic (SQS re-delivers) |
| AZ failure | Some workers unavailable | Workers in other AZs continue |
| SQS unavailable | Cannot enqueue/poll | Retry with exponential backoff |
| DynamoDB unavailable | Cannot update state | Retry with exponential backoff |
| EC2 API unavailable | Cannot launch workers | Manual intervention required |

### Disaster Recovery

**Backup Strategy**:
- DynamoDB: Enable point-in-time recovery (PITR)
- CloudWatch Logs: Export to S3 for long-term retention
- Configuration: SSM parameters backed up via scripts

**Recovery Procedures**:
1. Restore DynamoDB table from backup
2. Re-run setup scripts to recreate SQS queues
3. Launch workers to resume processing

### Monitoring and Alerting

**Key Metrics to Monitor**:
- Queue depth (Main Queue and DLQ)
- Worker count
- Job execution time (p50, p99)
- Error rate
- DLQ depth

**Recommended Alarms**:
- DLQ depth > 10 (systemic failures)
- Worker count = 0 (no processing capacity)
- Queue depth > 1000 (backlog building)
- Job execution time > 5 minutes (performance degradation)

**Dashboard Layout**:
```
┌─────────────────────────────────────────────────────┐
│ QueueCTL Dashboard                                  │
├─────────────────────────────────────────────────────┤
│ Queue Depth (Main)    │ Queue Depth (DLQ)          │
│ [Line Graph]          │ [Line Graph]               │
├─────────────────────────────────────────────────────┤
│ Jobs by State         │ Worker Count               │
│ [Pie Chart]           │ [Number Widget]            │
├─────────────────────────────────────────────────────┤
│ Job Execution Time    │ Error Rate                 │
│ [Line Graph]          │ [Line Graph]               │
└─────────────────────────────────────────────────────┘
```

### Maintenance

**Regular Tasks**:
- Review CloudWatch Logs for errors
- Monitor DLQ for failed jobs
- Update worker AMI with security patches
- Rotate IAM credentials
- Review and optimize configuration

**Upgrade Procedures**:
1. Deploy new worker code to S3 or Git
2. Update User Data script to pull new code
3. Terminate old workers gracefully
4. Launch new workers with updated code
5. Verify new workers are processing jobs

## Cost Analysis

### Monthly Cost Estimate

**Assumptions**:
- 1 million jobs per month
- 3 workers running 24/7 (t3.micro)
- Average job execution time: 30 seconds
- 100 MB logs per day

**Cost Breakdown**:

| Service | Usage | Unit Cost | Monthly Cost |
|---------|-------|-----------|--------------|
| SQS | 3M requests (enqueue + poll + delete) | $0.40/million | $1.20 |
| DynamoDB | 3M writes, 1M reads | $1.25/M writes, $0.25/M reads | $4.00 |
| EC2 | 3 × t3.micro × 730 hours | $0.0104/hour | $22.78 |
| CloudWatch Logs | 3 GB ingested, 3 GB stored | $0.50/GB + $0.03/GB | $1.59 |
| SSM | Standard parameters | Free | $0.00 |
| **Total** | | | **$29.57** |

**Cost Optimization Strategies**:

1. **Use Spot Instances**:
   - Save up to 90% on EC2 costs
   - Monthly savings: ~$20
   - New cost: ~$9.57/month

2. **Optimize Polling**:
   - Use long polling (already implemented)
   - Reduce empty receives by 50%
   - SQS savings: ~$0.60

3. **DynamoDB Provisioned Capacity**:
   - For predictable workloads
   - Potential savings: 30-50%
   - New cost: ~$2.00-2.80

4. **Terminate Idle Workers**:
   - Stop workers when queue is empty
   - Save EC2 costs during off-hours
   - Potential savings: 50-70% of EC2 costs

5. **CloudWatch Logs Retention**:
   - Set retention to 7 days instead of indefinite
   - Reduce storage costs by 75%
   - New cost: ~$0.52

**Optimized Monthly Cost**: ~$12-15 (with Spot Instances and optimizations)

### Cost Scaling

**Per 1 Million Jobs**:
- SQS: $1.20
- DynamoDB: $4.00
- CloudWatch Logs: $0.50
- **Total**: $5.70 (excluding EC2)

**Per Worker (24/7)**:
- t3.micro: $7.59/month (on-demand)
- t3.micro: $0.76/month (spot, 90% savings)

### Cost Monitoring

**Set up AWS Budgets**:
```bash
aws budgets create-budget \
  --account-id 123456789012 \
  --budget file://budget.json \
  --notifications-with-subscribers file://notifications.json
```

**Tag Resources**:
- Tag all resources with `Project=QueueCTL`
- Use Cost Explorer to track spending by tag
- Set up cost anomaly detection

## Conclusion

QueueCTL provides a robust, scalable job queue system built on AWS managed services. The architecture prioritizes reliability, observability, and cost-effectiveness while maintaining operational simplicity.

**Key Strengths**:
- Fully managed AWS services (no infrastructure to maintain)
- Automatic retries with exponential backoff
- Comprehensive logging and monitoring
- Dynamic configuration without code changes
- Horizontal scaling for high throughput

**Future Enhancements**:
- Auto-scaling based on queue depth
- Priority queues for job prioritization
- Scheduled jobs with EventBridge
- Container-based workers (ECS Fargate)
- Web dashboard for visualization

For implementation details, see the [Design Document](.kiro/specs/queuectl-aws-system/design.md).
