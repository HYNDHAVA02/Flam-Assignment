# QueueCTL Demo - Quick Start Guide

## Before Demo

### 1. Open TWO Command Prompt Windows

**Terminal 1** - For CLI commands (enqueue, status, list)
**Terminal 2** - For running the worker

---

## Terminal 1 Setup (CLI)

```cmd
cd C:\Users\hyndh\OneDrive\Desktop\Fl
venv\Scripts\activate
set_env.cmd
```

**Test it works:**
```cmd
queuectl status
```

You should see:
```
📊 Job Counts by State:
  ⏳ Pending:         0
  ...
  📈 Total:           0
```

---

## Terminal 2 Setup (Worker)

```cmd
cd C:\Users\hyndh\OneDrive\Desktop\Fl
venv\Scripts\activate
start_worker.cmd
```

**Leave this running!** It will process jobs automatically.

---

## Demo Commands (Run in Terminal 1)

### 1. Show Clean System
```cmd
queuectl status
```

### 2. Enqueue Jobs
```cmd
queuectl enqueue "{\"id\":\"demo-1\",\"command\":\"echo Hello Professor\"}"
queuectl enqueue "{\"id\":\"demo-2\",\"command\":\"date /t\"}"
queuectl enqueue "{\"id\":\"demo-3\",\"command\":\"echo Job 3 complete\"}"
```

### 3. List Pending Jobs
```cmd
queuectl list --state pending
```

### 4. Watch Status (jobs will process automatically)
```cmd
queuectl status
```

### 5. List Completed Jobs
```cmd
queuectl list --state completed
```

### 6. Show Error Handling
```cmd
rem Try duplicate ID
queuectl enqueue "{\"id\":\"demo-1\",\"command\":\"duplicate\"}"

rem Try invalid JSON
queuectl enqueue "not json"
```

### 7. Enqueue Failing Job
```cmd
queuectl enqueue "{\"id\":\"fail-1\",\"command\":\"exit 1\"}"
```

Watch Terminal 2 - it will retry 3 times!

### 8. Check DLQ
```cmd
queuectl dlq list
```

### 9. Show Configuration
```cmd
queuectl config get max_retries
queuectl config get worker_count
```

### 10. Final Status
```cmd
queuectl status
queuectl list
```

---

## Cleanup After Demo

**Terminal 2:** Press `Ctrl+C` to stop worker

**Terminal 1:**
```cmd
cleanup_demo.cmd
```

---

## If Something Goes Wrong

### Worker not starting?
```cmd
rem In Terminal 2, set variables manually:
set QUEUECTL_QUEUE_URL=https://sqs.us-east-1.amazonaws.com/970547351372/queuectl-main
set QUEUECTL_TABLE_NAME=queuectl-jobs
set AWS_REGION=us-east-1
python -m queuectl.worker.worker
```

### CLI commands not working?
```cmd
rem In Terminal 1, set variables manually:
set QUEUECTL_MAIN_QUEUE_URL=https://sqs.us-east-1.amazonaws.com/970547351372/queuectl-main
set QUEUECTL_DLQ_URL=https://sqs.us-east-1.amazonaws.com/970547351372/queuectl-dlq
set QUEUECTL_DYNAMODB_TABLE=queuectl-jobs
set AWS_REGION=us-east-1
```

### Need to restart everything?
```cmd
delete_all_resources.cmd
python scripts/setup_all.py
```

---

## Key Points to Mention

1. **Distributed System**: SQS + DynamoDB + EC2 workers
2. **Automatic Retry**: Failed jobs retry with exponential backoff
3. **Dead Letter Queue**: Failed jobs after max retries go to DLQ
4. **Real-time Monitoring**: Watch jobs process in real-time
5. **Production-Ready**: Error handling, validation, security
6. **AWS Integration**: All running on real AWS infrastructure

---

## Time Estimates

- Setup (both terminals): 1 minute
- Demo flow: 5-10 minutes
- Q&A: 5-10 minutes
- **Total: 15-20 minutes**

Good luck! 🚀
