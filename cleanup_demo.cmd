@echo off
REM QueueCTL Demo Cleanup Script
REM Clears all jobs but keeps AWS infrastructure

echo ========================================
echo QueueCTL Demo Cleanup
echo ========================================
echo.

echo Purging SQS Main Queue...
aws sqs purge-queue --queue-url https://sqs.us-east-1.amazonaws.com/970547351372/queuectl-main
if %errorlevel% equ 0 (
    echo [OK] Main queue purged
) else (
    echo [ERROR] Failed to purge main queue
)

echo.
echo Purging SQS Dead Letter Queue...
aws sqs purge-queue --queue-url https://sqs.us-east-1.amazonaws.com/970547351372/queuectl-dlq
if %errorlevel% equ 0 (
    echo [OK] DLQ purged
) else (
    echo [ERROR] Failed to purge DLQ
)

echo.
echo Scanning DynamoDB for jobs...
aws dynamodb scan --table-name queuectl-jobs --attributes-to-get id --query "Items[*].id.S" --output text > temp_job_ids.txt

echo Deleting jobs from DynamoDB...
for /f %%i in (temp_job_ids.txt) do (
    aws dynamodb delete-item --table-name queuectl-jobs --key "{\"id\":{\"S\":\"%%i\"}}" >nul 2>&1
    echo   Deleted job: %%i
)

del temp_job_ids.txt

echo.
echo ========================================
echo Cleanup Complete!
echo ========================================
echo.

echo Verifying clean state...
queuectl status

echo.
echo Ready for demo!
