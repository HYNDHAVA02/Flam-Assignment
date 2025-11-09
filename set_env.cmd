@echo off
REM QueueCTL Environment Variables
REM Run this before using queuectl commands: set_env.cmd

set QUEUECTL_MAIN_QUEUE_URL=https://sqs.us-east-1.amazonaws.com/970547351372/queuectl-main
set QUEUECTL_DLQ_URL=https://sqs.us-east-1.amazonaws.com/970547351372/queuectl-dlq
set QUEUECTL_DYNAMODB_TABLE=queuectl-jobs
set AWS_REGION=us-east-1

echo Environment variables set for QueueCTL
echo.
echo QUEUECTL_MAIN_QUEUE_URL: %QUEUECTL_MAIN_QUEUE_URL%
echo QUEUECTL_DLQ_URL: %QUEUECTL_DLQ_URL%
echo QUEUECTL_DYNAMODB_TABLE: %QUEUECTL_DYNAMODB_TABLE%
echo AWS_REGION: %AWS_REGION%
echo.
echo Ready to use queuectl commands!
