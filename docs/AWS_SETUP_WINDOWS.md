# Run ShopStream on real AWS from Windows 11 (step by step)

This guide takes the pipeline that already runs on your laptop and runs it on AWS:

```
S3 landing bucket ─┐
FX API ────────────┼─► EMR cluster (Spark): bronze ─► silver ─► gold ─► S3 lake bucket ─► Athena
Snowflake trial ───┘          ▲
                              │ creates the cluster, adds 3 steps, terminates it
                  Airflow in Docker Desktop on your laptop
```

Every command is for **Windows PowerShell** (Start menu → type `PowerShell` → open it). Copy each
grey block, paste it into PowerShell (right-click pastes), press Enter, and check the result
before moving on. Lines starting with `#` are comments: pasting them is harmless.

**Time:** about 2 to 3 hours the first time. **Money:** about $1 to $2 in total if you tear
everything down the same day (details in [Costs](#costs)). Nothing runs (or costs) overnight
except the tiny S3 storage, as long as you do Part 12.

Checked against current versions on 8 December 2026: AWS CLI v2 (2.32 or newer, for `aws login`),
EMR `emr-7.14.0` (Spark 3.5.8), Airflow `3.4.0`, Snowflake Spark connector `3.2.3-spark_3.5`.

---

## Contents
1. [AWS account, billing alerts and an admin user](#part-1-aws-account-billing-alerts-and-an-admin-user)
2. [Install the tools](#part-2-install-the-tools)
3. [Sign in from PowerShell](#part-3-sign-in-from-powershell)
4. [Create the S3 buckets](#part-4-create-the-s3-buckets)
5. [Create the IAM roles and the Airflow user](#part-5-create-the-iam-roles-and-the-airflow-user)
6. [Prepare the network](#part-6-prepare-the-network)
7. [Snowflake free trial](#part-7-snowflake-free-trial)
8. [Store the Snowflake key in Secrets Manager](#part-8-store-the-snowflake-key-in-secrets-manager)
9. [Upload the code and the sample orders](#part-9-upload-the-code-and-the-sample-orders)
10. [Start Airflow in Docker and run the DAG](#part-10-start-airflow-in-docker-and-run-the-dag)
11. [Check the output in S3 and Athena](#part-11-check-the-output-in-s3-and-athena)
12. [Tear everything down](#part-12-tear-everything-down)
- [Costs](#costs) · [Troubleshooting](#troubleshooting) · [What to say in an interview](#what-to-say-in-an-interview)

---

## Part 1: AWS account, billing alerts and an admin user

### 1.1 Create the account
1. Go to <https://aws.amazon.com/> → **Create an AWS account**. You need an email, a phone and a card.
2. **EMR is not part of the Free plan.** If AWS asks you to pick a plan, or later shows "Free plan"
   at the top of the console, upgrade to the **Paid plan** (console top-right: your account name →
   **Upgrade plan**). Any free credits you were given still apply after upgrading.
3. Pick the region **US East (N. Virginia) `us-east-1`** in the top-right region menu. Everything
   in this guide uses it.

### 1.2 Protect the root user
Console top-right → your account name → **Security credentials** → **Assign MFA device** →
use an authenticator app on your phone. The root user is only for emergencies from now on.

### 1.3 Billing alerts (do this before anything else)
1. Search bar → **Budgets** → **Create budget** → **Use a template**.
2. Pick **Zero spend budget**, enter your email, **Create**. You get an email as soon as anything costs money.
3. Create a second one: **Monthly cost budget**, amount **10** USD, your email, **Create**.

### 1.4 Create an admin user for daily work
1. Search bar → **IAM** → **Users** → **Create user**.
2. User name: `admin`. Tick **Provide user access to the AWS Management Console** →
   **I want to create an IAM user** → choose a password → untick "must create a new password". **Next**.
3. **Attach policies directly** → tick **AdministratorAccess** → **Next** → **Create user**.
4. Copy the **Console sign-in URL** shown (looks like `https://123456789012.signin.aws.amazon.com/console`).
5. Sign out, open that URL, sign in as `admin`. Add MFA for this user too (IAM → Users → admin → Security credentials).

---

## Part 2: Install the tools

You already have Python 3.11.9 (with the project's `.venv`), JDK 17 and the project folder.

### 2.1 AWS CLI v2
```powershell
msiexec.exe /i https://awscli.amazonaws.com/AWSCLIV2.msi
```
Click through the installer, then **close PowerShell and open a new window**, and check:
```powershell
aws --version
```
You need `aws-cli/2.32.0` or newer. If it is older, run the installer command again.

### 2.2 Docker Desktop
```powershell
winget install -e --id Docker.DockerDesktop
```
Restart Windows if asked. Start **Docker Desktop** from the Start menu, accept the terms, and let it
finish setting up WSL 2 (it may ask to install it: say yes). You can skip signing in to Docker.
In Docker Desktop → **Settings** → **Resources**, give it at least **4 GB** of memory. Then check:
```powershell
docker --version
docker compose version
```

### 2.3 Open the project and the venv
Use the **updated** project folder (this guide added files to it, such as `scripts\aws_env.ps1`,
`scripts\deploy_to_s3.ps1` and `airflow\docker-compose.yaml`). Change the path to where yours is:
```powershell
cd C:\path\to\aws-spark-medallion
.\.venv\Scripts\Activate.ps1
pip install cryptography
```
If PowerShell says running scripts is disabled, run this once and try again:
```powershell
Set-ExecutionPolicy -Scope CurrentUser RemoteSigned
```

---

## Part 3: Sign in from PowerShell

`aws login` opens your browser and uses your console sign-in, so no long-lived keys sit on your laptop.
```powershell
aws login
```
When asked for the region, type `us-east-1`. Sign in as **admin** in the browser window that opens.
Check it worked:
```powershell
aws sts get-caller-identity
```
You should see your 12-digit account number and `user/admin`. The login lasts up to 12 hours: if a
later command says your credentials expired, run `aws login` again.

Now load the names used by every later command. **Do this in every new PowerShell window** (the
leading dot and space matter):
```powershell
. .\scripts\aws_env.ps1
```
It prints your account id, the four bucket names (they end in your account id, because bucket names
must be unique across all of AWS) and a subnet id.

---

## Part 4: Create the S3 buckets

```powershell
foreach ($b in $LANDING, $LAKE, $ARTIFACTS, $LOGS) { aws s3 mb "s3://$b" --region $REGION }
aws s3 ls
```
You should see four `make_bucket:` lines and then the four buckets. New buckets already block
public access and encrypt data (SSE-S3) by default.

| Bucket | What goes in it |
|---|---|
| `shopstream-landing-dev-<id>` | Raw order files from the "order service" (you upload the samples) |
| `shopstream-lake-dev-<id>` | bronze, silver, gold, quarantine, audit, Athena results |
| `shopstream-artifacts-dev-<id>` | The code zip, main.py, config, bootstrap script, Snowflake jars |
| `shopstream-logs-dev-<id>` | EMR logs (where you look when a step fails) |

---

## Part 5: Create the IAM roles and the Airflow user

Three identities, each with only what it needs (this is a great interview talking point):
- **EMR service role**: lets the EMR service start EC2 machines for you.
- **EMR EC2 role** (inside an *instance profile*): what Spark on the cluster may do: read landing and
  code, write the lake and logs, read the Snowflake secret.
- **`shopstream-airflow` user**: what Airflow may do: create/step/terminate EMR clusters and look for
  the `_SUCCESS` file. It never sees data or Snowflake credentials.

### 5.1 Fill your account id and bucket names into the policy files
The files in `infra\iam` use placeholders. This writes ready-to-use copies to `build\iam`:
```powershell
New-Item -ItemType Directory -Force build\iam | Out-Null
foreach ($f in "emr_ec2_instance_profile_policy", "airflow_execution_role_policy", "emr_service_role_passrole_policy") {
    $text = (Get-Content "infra\iam\$f.json" -Raw).Replace("123456789012", $ACCOUNT_ID).Replace("us-east-1", $REGION)
    $text = $text -replace 'shopstream-(landing|lake|artifacts|logs)-dev', ('shopstream-$1-dev-' + $ACCOUNT_ID)
    $policy = $text | ConvertFrom-Json
    # We use S3's default encryption here, not our own KMS key, so drop the KMS statement.
    $policy.Statement = @($policy.Statement | Where-Object { $_.Sid -ne "UseLakeKmsKey" })
    $policy | ConvertTo-Json -Depth 10 | Set-Content -Encoding ascii "build\iam\$f.json"
}
Get-Content build\iam\airflow_execution_role_policy.json
```
Check the printed policy shows your account id and bucket names ending in your account id.

### 5.2 EMR service role
```powershell
aws iam create-role --role-name shopstream-emr-service-role --assume-role-policy-document file://infra/iam/trust_emr_service.json
aws iam attach-role-policy --role-name shopstream-emr-service-role --policy-arn arn:aws:iam::aws:policy/service-role/AmazonEMRServicePolicy_v2
aws iam put-role-policy --role-name shopstream-emr-service-role --policy-name shopstream-emr-passrole --policy-document file://build/iam/emr_service_role_passrole_policy.json
```
Why the third command: the AWS managed policy may only hand the EC2 role called `EMR_EC2_DefaultRole`
to the machines. Ours has a different name, so we allow that one role explicitly.

### 5.3 EMR EC2 role and instance profile
```powershell
aws iam create-role --role-name shopstream-emr-ec2-role --assume-role-policy-document file://infra/iam/trust_ec2.json
aws iam put-role-policy --role-name shopstream-emr-ec2-role --policy-name shopstream-emr-ec2 --policy-document file://build/iam/emr_ec2_instance_profile_policy.json
aws iam create-instance-profile --instance-profile-name shopstream-emr-ec2-profile
aws iam add-role-to-instance-profile --instance-profile-name shopstream-emr-ec2-profile --role-name shopstream-emr-ec2-role
```

### 5.4 EMR's own cleanup role (one time per account)
```powershell
aws iam create-service-linked-role --aws-service-name elasticmapreduce.amazonaws.com
```
If it says the role **already exists**, that is fine.

### 5.5 The Airflow user
```powershell
aws iam create-user --user-name shopstream-airflow
aws iam put-user-policy --user-name shopstream-airflow --policy-name shopstream-airflow --policy-document file://build/iam/airflow_execution_role_policy.json
```
Its access key is created in Part 10 and goes straight into a file, so you never copy it by hand.

---

## Part 6: Prepare the network

A production setup puts EMR in a **private subnet with a NAT gateway**. A NAT gateway costs about
**$33 a month** even when idle, so for this demo EMR runs in a **public subnet of the default VPC**
(the cluster still needs internet access to call the FX API and Snowflake). Say this trade-off out
loud in interviews.

### 6.1 Check the subnet
```powershell
Write-Host "Subnet: $SUBNET_ID   VPC: $VPC_ID"
```
Both must start with `subnet-` and `vpc-`. If the subnet shows `None`, your account has no default
VPC: run `aws ec2 create-default-vpc`, then `. .\scripts\aws_env.ps1` again.

### 6.2 Tag it for EMR
The EMR v2 managed policy only works on resources with this tag (EMR also tags the cluster itself;
the DAG adds that tag for you):
```powershell
aws ec2 create-tags --resources $SUBNET_ID $VPC_ID --tags Key=for-use-with-amazon-emr-managed-policies,Value=true
```

### 6.3 Check your EC2 vCPU limit
The cluster is 2 machines with 4 vCPUs each (8 vCPUs). Brand-new accounts sometimes have a lower limit.
```powershell
aws service-quotas get-service-quota --service-code ec2 --quota-code L-1216C47A --query "Quota.Value"
```
If it prints less than `8`, request more (free, usually approved within minutes to hours):
```powershell
aws service-quotas request-service-quota-increase --service-code ec2 --quota-code L-1216C47A --desired-value 16
```

---

## Part 7: Snowflake free trial

### 7.1 Sign up
1. Go to <https://signup.snowflake.com/>. No card is needed; you get free credits for 30 days.
2. Choose any edition, cloud **AWS**, region **US East (N. Virginia)** (same region as your AWS stuff).
3. Activate from the email, set a username and password, and open **Snowsight** (the web UI).

### 7.2 Create the warehouse, tables, role and service user
1. In Snowsight: **Projects** → **Worksheets** → **+** (new SQL worksheet).
2. Open `infra\sql\snowflake_source_tables.sql` in Notepad, copy all of it, paste into the worksheet.
3. Click the drop-down arrow next to the blue Run button → **Run All**. Every statement should succeed.

### 7.3 Load the sample customers and products
Same again with `infra\sql\snowflake_load_sample_data.sql` (new worksheet, paste, **Run All**).
The last result should show `customers 150` and `products 40`.

### 7.4 Find your account URL
Run this in a worksheet:
```sql
SELECT LOWER(CURRENT_ORGANIZATION_NAME() || '-' || CURRENT_ACCOUNT_NAME()) || '.snowflakecomputing.com' AS url;
```
Copy the result, for example `abcdefg-xy12345.snowflakecomputing.com`. If it contains an underscore
`_`, replace it with a hyphen `-`.

### 7.5 Create the key pair for the service user
Snowflake is phasing out password-only logins, and the `SVC_SHOPSTREAM` user is `TYPE = SERVICE`,
which cannot have a password at all. It logs in with a key pair instead. Back in PowerShell (venv
active, in the project folder), paste your URL:
```powershell
python scripts\make_snowflake_keypair.py --account-url abcdefg-xy12345.snowflakecomputing.com
```
It writes three files into a `secrets\` folder (Git ignores it) and prints an `ALTER USER ...` line.
Copy that whole line, paste it into a Snowsight worksheet and run it. Check with:
```sql
DESC USER SVC_SHOPSTREAM;
```
The `RSA_PUBLIC_KEY_FP` row should have a value starting with `SHA256:`.

---

## Part 8: Store the Snowflake key in Secrets Manager

The cluster reads this secret at runtime, so no credential sits in code, config or Airflow.
```powershell
aws secretsmanager create-secret --name $SECRET_ID --secret-string file://secrets/snowflake_secret.json
```
You should see an `ARN` ending in `shopstream/snowflake-xxxxxx`. Keep the `secrets\` folder private,
and delete it after Part 12.

---

## Part 9: Upload the code and the sample orders

### 9.1 Deploy the code and jars
```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\deploy_to_s3.ps1 -ArtifactsBucket $ARTIFACTS
aws s3 ls "s3://$ARTIFACTS/" --recursive
```
The jar downloads are about 100 MB, so give it a minute. You should see 4 files under `code/current/`
and 2 jars under `jars/`.

### 9.2 Pretend to be the order service
Upload the three sample days. Each day folder ends with an empty `_SUCCESS` file, which is the signal
Airflow waits for:
```powershell
aws s3 cp sample_data\landing\orders "s3://$LANDING/orders/" --recursive
aws s3 ls "s3://$LANDING/orders/" --recursive
```

---

## Part 10: Start Airflow in Docker and run the DAG

### 10.1 Create the Airflow user's key and the settings file
This creates an access key for `shopstream-airflow` and writes it, with all settings, to `airflow\.env`.
That file is in `.gitignore`: never commit or share it.
```powershell
$key = aws iam create-access-key --user-name shopstream-airflow | ConvertFrom-Json
@"
AWS_ACCESS_KEY_ID=$($key.AccessKey.AccessKeyId)
AWS_SECRET_ACCESS_KEY=$($key.AccessKey.SecretAccessKey)
AWS_DEFAULT_REGION=$REGION
AWS_REGION=$REGION
SHOPSTREAM_ENV=$ENV_NAME
SHOPSTREAM_LANDING_BUCKET=$LANDING
SHOPSTREAM_LAKE_BUCKET=$LAKE
SHOPSTREAM_ARTIFACTS_BUCKET=$ARTIFACTS
SHOPSTREAM_LOGS_BUCKET=$LOGS
SHOPSTREAM_EMR_SUBNET_ID=$SUBNET_ID
SHOPSTREAM_EMR_RELEASE=emr-7.14.0
SHOPSTREAM_EMR_CORE_COUNT=1
SHOPSTREAM_SNOWFLAKE_SECRET_ID=$SECRET_ID
SHOPSTREAM_SCHEDULE=none
"@ | Set-Content -Encoding ascii airflow\.env
Get-Content airflow\.env | Select-String -NotMatch "SECRET_ACCESS_KEY"
```
Notes: `SHOPSTREAM_EMR_CORE_COUNT=1` makes the cluster 1 primary + 1 core node (plenty for the
sample data, half the cost). `SHOPSTREAM_SCHEDULE=none` means the DAG only runs when you trigger it,
so it never starts a cluster by itself at 03:00.

### 10.2 Start Airflow
Make sure Docker Desktop is running, then:
```powershell
cd airflow
docker compose up -d
docker compose logs -f airflow
```
The first start downloads the Airflow image (about 1.5 GB). Wait until the log goes quiet and
mentions the API server listening on port 8080, then press **Ctrl+C** (this only stops showing the
log; Airflow keeps running). Open <http://localhost:8080>. There is no login page: the UI only
listens on your own laptop.

`airflow\docker-compose.yaml` is one container running `airflow standalone` (scheduler, DAG
processor, triggerer and web UI together), with the Amazon provider already in the image. The
`aws_default` connection is defined by the `AIRFLOW_CONN_AWS_DEFAULT` variable in that file, and the
keys come from `.env`.

### 10.3 Check the DAG loaded
```powershell
docker compose exec airflow airflow dags list-import-errors
docker compose exec airflow airflow dags list | Select-String shopstream
```
The first should say there are no errors; the second should show `shopstream_medallion_emr`. (A new
DAG can take up to a minute to appear.)

### 10.4 Run day 1
New DAGs start paused. Unpause it, then trigger one run for 4 December 2026:
```powershell
docker compose exec airflow airflow dags unpause shopstream_medallion_emr
docker compose exec airflow airflow dags trigger shopstream_medallion_emr -l 2026-12-04T03:00:00+00:00
```
(In the UI you can do the same: open the DAG → **Trigger** → set the **logical date** to
2026-12-04 03:00 UTC. Always set the logical date: the DAG uses it as the run date.)

What happens now (open the DAG in the UI and click the run to watch it):

| Task | What it does | Typical time |
|---|---|---|
| `wait_for_orders` | Finds `orders/dt=2026-12-04/_SUCCESS` | seconds |
| `create_emr_cluster` | Starts the EMR cluster (**billing starts here**) | 1 min to ask, then 7 to 10 min to boot |
| `add_bronze_step` / `watch_bronze_step` | Spark: S3 + FX API + Snowflake → bronze | 2 to 4 min |
| `add_silver_step` / `watch_silver_step` | Clean, validate, dedupe, merge late updates | 2 to 3 min |
| `add_gold_step` / `watch_gold_step` | USD conversion, aggregates, customer LTV | 2 to 3 min |
| `terminate_emr_cluster` | Always runs, even after a failure (**billing stops here**) | 1 min |

You can also watch in the AWS console: search **EMR** → **Clusters**, or from PowerShell:
```powershell
aws emr list-clusters --active --query "Clusters[].[Id,Name,Status.State]" --output table
```

### 10.5 Run days 2 and 3, one at a time and in order
Day 2 updates orders from day 1 (late shipments and cancellations), so order matters. Wait until
the previous run is green (success), then:
```powershell
docker compose exec airflow airflow dags trigger shopstream_medallion_emr -l 2026-12-05T03:00:00+00:00
```
and after that one succeeds:
```powershell
docker compose exec airflow airflow dags trigger shopstream_medallion_emr -l 2026-12-06T03:00:00+00:00
cd ..
```
Each run starts and stops its own cluster (that is the "transient cluster" pattern).

---

## Part 11: Check the output in S3 and Athena

### 11.1 Look at the lake
```powershell
aws s3 ls "s3://$LAKE/" 
aws s3 ls "s3://$LAKE/gold/" --recursive --summarize --human-readable
```
You should see `bronze/`, `silver/`, `gold/`, `quarantine/` and `audit/`, with gold folders such as
`fact_sales/order_date=2026-12-04/`.

### 11.2 Query gold with Athena
Tell Athena where to save query results (one time):
```powershell
aws athena update-work-group --work-group primary --configuration-updates "ResultConfigurationUpdates={OutputLocation=s3://$LAKE/athena-results/}"
```
Make a copy of the table definitions with your bucket name and open it:
```powershell
(Get-Content infra\sql\athena_gold_tables.sql -Raw).Replace("shopstream-lake-dev", $LAKE) | Set-Content -Encoding ascii build\athena_gold_tables.sql
notepad build\athena_gold_tables.sql
```
In the AWS console, search **Athena** → **Query editor**. Athena runs **one statement at a time**:
paste the `CREATE DATABASE` statement and click **Run**, then each `CREATE EXTERNAL TABLE` statement
on its own. Then try:
```sql
SELECT order_date, country, SUM(revenue_usd) AS revenue_usd
FROM shopstream_gold.agg_daily_sales
GROUP BY 1, 2
ORDER BY 1, 3 DESC;
```
```sql
SELECT value_segment, COUNT(*) AS customers, ROUND(AVG(lifetime_revenue_usd), 2) AS avg_ltv
FROM shopstream_gold.customer_ltv
GROUP BY 1
ORDER BY 3 DESC;
```
The totals should match your local run (about $320K revenue over the 3 days). If the numbers match
your laptop, the same code produced the same result on a real cluster: say exactly that in interviews.

Take screenshots now (Airflow graph all green, EMR cluster steps, the Athena result) for your
GitHub README and your interview stories.

---

## Part 12: Tear everything down

Do this when you are done for the day. Run it in the project folder with `. .\scripts\aws_env.ps1` loaded.

### 12.1 Stop Airflow and make sure no cluster is running
```powershell
cd airflow; docker compose down -v; cd ..
aws emr list-clusters --active --query "Clusters[].Id" --output text
```
If that prints a cluster id like `j-ABC123`, terminate it:
`aws emr terminate-clusters --cluster-ids j-ABC123`

### 12.2 Delete the buckets, secret and Athena tables
```powershell
foreach ($b in $LANDING, $LAKE, $ARTIFACTS, $LOGS) { aws s3 rb "s3://$b" --force }
aws secretsmanager delete-secret --secret-id $SECRET_ID --force-delete-without-recovery
aws glue delete-database --name shopstream_gold
```

### 12.3 Delete the IAM user and roles
```powershell
foreach ($k in (aws iam list-access-keys --user-name shopstream-airflow --query "AccessKeyMetadata[].AccessKeyId" --output text) -split "\s+") {
    if ($k) { aws iam delete-access-key --user-name shopstream-airflow --access-key-id $k }
}
aws iam delete-user-policy --user-name shopstream-airflow --policy-name shopstream-airflow
aws iam delete-user --user-name shopstream-airflow

aws iam remove-role-from-instance-profile --instance-profile-name shopstream-emr-ec2-profile --role-name shopstream-emr-ec2-role
aws iam delete-instance-profile --instance-profile-name shopstream-emr-ec2-profile
aws iam delete-role-policy --role-name shopstream-emr-ec2-role --policy-name shopstream-emr-ec2
aws iam delete-role --role-name shopstream-emr-ec2-role

aws iam delete-role-policy --role-name shopstream-emr-service-role --policy-name shopstream-emr-passrole
aws iam detach-role-policy --role-name shopstream-emr-service-role --policy-arn arn:aws:iam::aws:policy/service-role/AmazonEMRServicePolicy_v2
aws iam delete-role --role-name shopstream-emr-service-role
```

### 12.4 Things you can leave
- The `ElasticMapReduce-master` / `-slave` security groups EMR created in the default VPC, and the
  subnet tags: free.
- The `admin` user and your budgets: keep them.
- Snowflake: with no card on file the trial simply ends after 30 days. To clean up anyway, run
  `DROP DATABASE SHOPSTREAM; DROP WAREHOUSE ETL_WH; DROP USER SVC_SHOPSTREAM; DROP ROLE ETL_READER;`.
- Delete the local `secrets\` folder and `airflow\.env` (both contain keys).

### 12.5 Check the bill
The next day, open **Billing and Cost Management** → **Bills** (or **Cost Explorer**) and check the
total. Your zero-spend budget will also have emailed you about the first cents.

---

## Costs

Prices are on-demand in `us-east-1` and approximate; check the [EMR pricing page](https://aws.amazon.com/emr/pricing/)
for the current numbers.

| Item | Rough price | This guide |
|---|---|---|
| EMR cluster, 2 x `m6g.xlarge` (EC2 about $0.154/h + EMR fee about $0.039/h each) | about $0.39 per hour while running | 3 runs x about 20 min ≈ **$0.40** |
| EBS disks and public IPv4 addresses on the cluster nodes | a few cents per hour | **< $0.05** |
| S3 storage and requests (a few MB) | pennies | **< $0.01** |
| Athena ($5 per TB scanned; these queries scan KB) | pennies | **< $0.01** |
| Secrets Manager ($0.40 per secret per month, prorated) | | **< $0.05** if deleted the same day |
| Airflow in Docker on your laptop (instead of MWAA, which starts at hundreds of dollars a month) | free | **$0** |
| NAT gateway (avoided by using a public subnet) | about $33 per month | **$0** |
| Snowflake trial (XSMALL warehouse that suspends after 60 s) | free trial credits | **$0** |
| **Total** | | **about $1 to $2** |

Cost guardrails already in the code:
- `terminate_emr_cluster` uses `trigger_rule="all_done"`, so the cluster is terminated even when a step fails.
- The cluster has an **idle auto-termination of 1 hour** as a second safety net, in case Airflow dies mid-run.
- `create_emr_cluster` has `retries=0`, so a retry can never leave two clusters running.

The one way to waste money: stopping Docker (or closing the laptop) in the middle of a run. If
that happens, run `aws emr list-clusters --active` and terminate anything listed.

---

## Troubleshooting

| Symptom | Likely cause and fix |
|---|---|
| `aws` says credentials expired / not signed in | Run `aws login` again, then `. .\scripts\aws_env.ps1`. |
| `aws s3 mb` says the bucket name is not available | Someone else owns that name. Change `$ENV_NAME` in `scripts\aws_env.ps1` (e.g. `dev2`), reload it, and use the same name everywhere. |
| `create_emr_cluster` fails with `AccessDenied ... iam:PassRole` | The Airflow policy does not match the role names or account id. Re-run 5.1 and the `put-user-policy` line in 5.5. |
| Cluster fails with "not authorized" on `ec2:CreateSecurityGroup` / `RunInstances`, or mentions a missing tag | The subnet and VPC tag is missing (6.2), or the service role is missing its PassRole policy (5.2). |
| EMR says your account is not allowed to use the service | Your account is on the Free plan: upgrade to the Paid plan (1.1). |
| Cluster fails with an instance type not supported in the AZ | Change `${REGION}a` to `${REGION}b` in `scripts\aws_env.ps1`, reload it, tag the new subnet (6.2), rewrite `.env` (10.1), then `docker compose up -d` again. |
| Cluster fails with a vCPU limit error | See 6.3. |
| `TERMINATED_WITH_ERRORS`, bootstrap action failed | Look at `s3://<logs bucket>/emr/<cluster id>/node/<instance id>/bootstrap-actions/1/stderr.gz`. |
| A `watch_*_step` task fails | Open the step's logs: EMR console → your cluster → **Steps** → the failed step → **stderr**. Or `aws s3 ls "s3://$LOGS/emr/" --recursive` and look under `steps/` and `containers/`. The Python traceback is near the end. |
| Bronze fails with `JWT token is invalid` or an authentication error from Snowflake | The public key was not set (7.5), or the URL in the secret is wrong (7.4). Fix it, then `aws secretsmanager put-secret-value --secret-id $SECRET_ID --secret-string file://secrets/snowflake_secret.json`. |
| Bronze fails on the FX API | The cluster cannot reach the internet: make sure you used a default-VPC (public) subnet. |
| Airflow UI does not open | Is Docker Desktop running? `cd airflow; docker compose ps; docker compose logs airflow`. |
| DAG not listed | `docker compose exec airflow airflow dags list-import-errors`. Usually an env value missing in `.env`. |
| A run stays in `queued` | The DAG is paused: run the `unpause` command in 10.4. |

After fixing something, clear the failed task in the Airflow UI (task → **Clear**) or trigger the
same logical date again: every write is idempotent, so re-running a day is safe.

---

## What to say in an interview

- **"Why a transient cluster?"** Daily batch: pay only for ~20 minutes a day. The terminate task
  runs on success or failure, plus an idle auto-termination as a safety net.
- **"How do Airflow and EMR authenticate?"** Airflow has an IAM identity that can only create, step and
  terminate EMR clusters, and pass exactly two roles. The cluster's instance profile reads the data
  and the Snowflake secret. Airflow never touches data or credentials.
- **"How does Spark log in to Snowflake?"** A `TYPE=SERVICE` user with key-pair auth, private key in
  Secrets Manager, read at runtime by the driver. Least-privilege `ETL_READER` role.
- **"Why a public subnet?"** Cost for a demo. In production: private subnet, NAT gateway for the FX
  API and Snowflake, an S3 gateway endpoint so S3 traffic skips the NAT, maybe Snowflake PrivateLink.
- **"What would you change for production?"** Terraform/CDK instead of CLI commands, MWAA or Airflow
  on EKS, CI to deploy the code, KMS key for the lake, Iceberg tables with `MERGE INTO`, EMR Serverless
  if cluster tuning is not worth managing, alerts on failure.
