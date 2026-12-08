# Names used by every command in docs/AWS_SETUP_WINDOWS.md.
# Load it at the start of every new PowerShell window (note the dot and the space):
#     . .\scripts\aws_env.ps1
# Bucket names must be unique across all of AWS, so they end with your 12-digit account id.

$REGION = "us-east-1"
$ACCOUNT_ID = (aws sts get-caller-identity --query Account --output text)
if ($LASTEXITCODE -ne 0 -or -not $ACCOUNT_ID) {
    Write-Host "Not signed in to AWS. Run:  aws login   and then load this file again." -ForegroundColor Red
    return
}
$ENV_NAME  = "dev"
$LANDING   = "shopstream-landing-$ENV_NAME-$ACCOUNT_ID"
$LAKE      = "shopstream-lake-$ENV_NAME-$ACCOUNT_ID"
$ARTIFACTS = "shopstream-artifacts-$ENV_NAME-$ACCOUNT_ID"
$LOGS      = "shopstream-logs-$ENV_NAME-$ACCOUNT_ID"
$SECRET_ID = "shopstream/snowflake"
$env:AWS_DEFAULT_REGION = $REGION
$env:AWS_PAGER = ""   # stop the AWS CLI from opening a pager for long output

Write-Host "Account : $ACCOUNT_ID   Region: $REGION"
Write-Host "Buckets : $LANDING, $LAKE, $ARTIFACTS, $LOGS"

# Default-VPC subnet in zone "a" of the region: EMR runs here (public subnet, so no NAT gateway to pay for).
$SUBNET_ID = (aws ec2 describe-subnets --filters "Name=default-for-az,Values=true" "Name=availability-zone,Values=${REGION}a" --query "Subnets[0].SubnetId" --output text)
$VPC_ID    = (aws ec2 describe-subnets --subnet-ids $SUBNET_ID --query "Subnets[0].VpcId" --output text 2>$null)
Write-Host "Subnet  : $SUBNET_ID  (VPC $VPC_ID)"
