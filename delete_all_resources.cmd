@echo off
REM Complete AWS Resource Deletion Script for QueueCTL
REM WARNING: This will delete ALL QueueCTL resources from AWS

echo ========================================
echo QueueCTL - DELETE ALL RESOURCES
echo ========================================
echo.
echo WARNING: This will permanently delete:
echo   - SQS Queues (Main + DLQ)
echo   - DynamoDB Table
echo   - SSM Parameters
echo   - IAM Role and Policy
echo.
set /p confirm="Are you sure? Type 'yes' to continue: "
if not "%confirm%"=="yes" (
    echo Cancelled.
    exit /b 0
)

echo.
echo Starting deletion...
echo.

REM ========================================
REM 1. Delete SQS Queues
REM ========================================
echo [1/5] Deleting SQS Main Queue...
aws sqs delete-queue --queue-url https://sqs.us-east-1.amazonaws.com/970547351372/queuectl-main 2>nul
if %errorlevel% equ 0 (
    echo   [OK] Main queue deleted
) else (
    echo   [SKIP] Main queue not found or already deleted
)

echo [1/5] Deleting SQS Dead Letter Queue...
aws sqs delete-queue --queue-url https://sqs.us-east-1.amazonaws.com/970547351372/queuectl-dlq 2>nul
if %errorlevel% equ 0 (
    echo   [OK] DLQ deleted
) else (
    echo   [SKIP] DLQ not found or already deleted
)

REM ========================================
REM 2. Delete DynamoDB Table
REM ========================================
echo.
echo [2/5] Deleting DynamoDB Table...
aws dynamodb delete-table --table-name queuectl-jobs 2>nul
if %errorlevel% equ 0 (
    echo   [OK] DynamoDB table deletion initiated
    echo   [INFO] Table deletion takes ~1 minute to complete
) else (
    echo   [SKIP] DynamoDB table not found or already deleted
)

REM ========================================
REM 3. Delete SSM Parameters
REM ========================================
echo.
echo [3/5] Deleting SSM Parameters...
aws ssm delete-parameter --name /queuectl/max_retries 2>nul
aws ssm delete-parameter --name /queuectl/backoff_base 2>nul
aws ssm delete-parameter --name /queuectl/poll_interval 2>nul
aws ssm delete-parameter --name /queuectl/worker_count 2>nul
aws ssm delete-parameter --name /queuectl/visibility_timeout 2>nul
aws ssm delete-parameter --name /queuectl/max_runtime 2>nul
echo   [OK] SSM parameters deleted

REM ========================================
REM 4. Delete IAM Role
REM ========================================
echo.
echo [4/5] Deleting IAM Role...

REM First, detach all policies
echo   Detaching policies from role...
for /f "tokens=*" %%p in ('aws iam list-attached-role-policies --role-name queuectl-worker-role --query "AttachedPolicies[*].PolicyArn" --output text 2^>nul') do (
    aws iam detach-role-policy --role-name queuectl-worker-role --policy-arn %%p 2>nul
    echo   [OK] Detached policy: %%p
)

REM Delete inline policies if any
for /f "tokens=*" %%p in ('aws iam list-role-policies --role-name queuectl-worker-role --query "PolicyNames[*]" --output text 2^>nul') do (
    aws iam delete-role-policy --role-name queuectl-worker-role --policy-name %%p 2>nul
    echo   [OK] Deleted inline policy: %%p
)

REM Delete instance profile association
aws iam remove-role-from-instance-profile --instance-profile-name queuectl-worker-role --role-name queuectl-worker-role 2>nul
aws iam delete-instance-profile --instance-profile-name queuectl-worker-role 2>nul

REM Delete the role
aws iam delete-role --role-name queuectl-worker-role 2>nul
if %errorlevel% equ 0 (
    echo   [OK] IAM role deleted
) else (
    echo   [SKIP] IAM role not found or already deleted
)

REM ========================================
REM 5. Delete IAM Policy
REM ========================================
echo.
echo [5/5] Deleting IAM Policy...

REM Get policy ARN
for /f "tokens=*" %%a in ('aws iam list-policies --query "Policies[?PolicyName==`queuectl-worker-policy`].Arn" --output text 2^>nul') do (
    set POLICY_ARN=%%a
)

if defined POLICY_ARN (
    REM Delete all policy versions except default
    for /f "tokens=*" %%v in ('aws iam list-policy-versions --policy-arn %POLICY_ARN% --query "Versions[?IsDefaultVersion==`false`].VersionId" --output text 2^>nul') do (
        aws iam delete-policy-version --policy-arn %POLICY_ARN% --version-id %%v 2>nul
    )
    
    REM Delete the policy
    aws iam delete-policy --policy-arn %POLICY_ARN% 2>nul
    if %errorlevel% equ 0 (
        echo   [OK] IAM policy deleted
    ) else (
        echo   [ERROR] Failed to delete IAM policy
    )
) else (
    echo   [SKIP] IAM policy not found or already deleted
)

REM ========================================
REM 6. Delete CloudWatch Log Groups (Optional)
REM ========================================
echo.
echo [OPTIONAL] Deleting CloudWatch Log Groups...
aws logs delete-log-group --log-group-name /queuectl/workers 2>nul
aws logs delete-log-group --log-group-name /queuectl/jobs 2>nul
echo   [OK] CloudWatch log groups deleted (if they existed)

echo.
echo ========================================
echo Deletion Complete!
echo ========================================
echo.
echo All QueueCTL resources have been deleted from AWS.
echo.
echo To recreate the infrastructure, run:
echo   python scripts/setup_all.py
echo.
