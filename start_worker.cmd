@echo off
REM Start QueueCTL Worker
REM Run this in a separate terminal window

echo ========================================
echo Starting QueueCTL Worker
echo ========================================
echo.

REM Set worker environment variables
set QUEUECTL_QUEUE_URL=https://sqs.us-east-1.amazonaws.com/970547351372/queuectl-main
set QUEUECTL_TABLE_NAME=queuectl-jobs
set AWS_REGION=us-east-1

echo Environment configured:
echo   Queue URL: %QUEUECTL_QUEUE_URL%
echo   Table: %QUEUECTL_TABLE_NAME%
echo   Region: %AWS_REGION%
echo.
echo Starting worker...
echo Press Ctrl+C to stop
echo.

python -m queuectl.worker.worker
