# AWS setup (dev account)

Everything here is a manual first version. The natural next step is to put it in Terraform or CDK.

**On Windows, or doing this for the first time? Follow [docs/AWS_SETUP_WINDOWS.md](../docs/AWS_SETUP_WINDOWS.md)**: exact PowerShell commands,
local Airflow in Docker instead of MWAA, a public subnet instead of a NAT gateway, and a teardown section.
This page is the production-shaped reference.
Placeholders: account `123456789012`, region `us-east-1`, env `dev`.

## 1. Buckets

| Bucket | Purpose | Who writes | Lifecycle |
|---|---|---|---|
| `shopstream-landing-dev` | Raw files from the order service (`orders/dt=YYYY-MM-DD/*.json` + `_SUCCESS`) | Upstream producer | Expire after 30 days (bronze keeps a copy) |
| `shopstream-lake-dev` | `bronze/`, `silver/`, `gold/`, `quarantine/`, `audit/` | EMR | Bronze to Glacier IR after 90 days; `silver/_staging/` expire after 2 days |
| `shopstream-artifacts-dev` | `code/current/` (zip, main.py, yaml, bootstrap), `jars/` | CI | Versioning on, so you can roll back code |
| `shopstream-logs-dev` | EMR logs (`emr/`) | EMR | Expire after 30 days |

All buckets: Block Public Access on, SSE-KMS (one key for the lake), versioning on for artifacts,
and a bucket policy that denies non-TLS requests (`aws:SecureTransport = false`).

Lake layout after a run:
```
s3://shopstream-lake-dev/
  bronze/orders/ingest_date=2026-12-04/part-*.parquet
  bronze/fx_rates/ingest_date=2026-12-04/
  bronze/customers/ingest_date=2026-12-04/
  bronze/products/ingest_date=2026-12-04/
  silver/orders/order_date=2026-12-04/
  silver/order_lines/order_date=2026-12-04/
  silver/fx_rates/rate_date=2026-12-04/
  silver/customers/            (current state, full overwrite)
  silver/products/
  gold/fact_sales/order_date=2026-12-04/
  gold/agg_daily_sales/order_date=2026-12-04/
  gold/agg_top_products/order_date=2026-12-04/
  gold/customer_ltv/           (full overwrite daily)
  quarantine/orders/run_date=2026-12-04/
  audit/dq_results/layer=silver/run_date=2026-12-04/
```

## 2. IAM
See [iam/README.md](iam/README.md). Create:
1. `shopstream-emr-service-role` with `AmazonEMRServicePolicy_v2` plus `iam/emr_service_role_passrole_policy.json` (the managed policy can only pass `EMR_EC2_DefaultRole`).
2. `shopstream-emr-ec2-role` + instance profile `shopstream-emr-ec2-profile` with `iam/emr_ec2_instance_profile_policy.json`.
3. Attach `iam/airflow_execution_role_policy.json` to the MWAA execution role.

## 3. Snowflake secret
```bash
python scripts/make_snowflake_keypair.py --account-url ORG-ACCOUNT.snowflakecomputing.com
aws secretsmanager create-secret --name shopstream/snowflake --secret-string file://secrets/snowflake_secret.json
```
Key-pair auth (`pem_private_key` in the secret) is the default: Snowflake is phasing out password-only
logins and `TYPE=SERVICE` users cannot have passwords. The code still accepts `password` for old setups.
Create the warehouse, tables, `ETL_READER` role and `SVC_SHOPSTREAM` user with `sql/snowflake_source_tables.sql`,
then load the demo rows with `sql/snowflake_load_sample_data.sql`.

## 4. Network
- EMR in a **private subnet** with a NAT gateway: it needs outbound HTTPS to the FX API and Snowflake.
- S3 **gateway VPC endpoint** so S3 traffic does not go through (and pay for) the NAT.
- Optional: Snowflake PrivateLink instead of the public endpoint; Secrets Manager interface endpoint.

## 5. Airflow (MWAA)
- Put `airflow/dags/shopstream_medallion_emr.py` in the MWAA DAGs S3 folder.
- `apache-airflow-providers-amazon` is preinstalled on MWAA.
- Set the `SHOPSTREAM_*` environment variables (bucket names, subnet id, role names, EMR release).
- `aws_default` connection: on MWAA leave it empty so it uses the execution role.

## 6. Deploy code and run
```bash
ARTIFACTS_BUCKET=shopstream-artifacts-dev ./scripts/deploy_to_s3.sh
# upload sample orders to the landing bucket to simulate the producer
aws s3 cp --recursive sample_data/landing/orders s3://shopstream-landing-dev/orders/
# then trigger the DAG for 2026-12-04 from the Airflow UI or CLI:
airflow dags trigger shopstream_medallion_emr --logical-date 2026-12-04T03:00:00+00:00
```

## Rough cost per daily run (check the EMR pricing page for your region)
3 x m6g.xlarge (about $0.19/hour each for EC2 plus the EMR fee in us-east-1) for ~20-30 min: about $0.30 a run.
The NAT gateway in section 4 is a fixed ~$33/month plus data, which is why the Windows guide uses a public subnet.
MWAA's smallest environment is the bigger fixed cost (hundreds of dollars a month). For a
personal demo, run Airflow locally (`airflow standalone`) against your AWS account instead.
