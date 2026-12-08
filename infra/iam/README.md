# IAM: who can do what

Least privilege, one role per actor. Replace `123456789012`, bucket names and the KMS key id.

| Role | Used by | Policy file | Why |
|---|---|---|---|
| `shopstream-emr-service-role` | EMR service | AWS managed `AmazonEMRServicePolicy_v2` + inline `emr_service_role_passrole_policy.json` | Lets EMR launch EC2, ENIs, security groups. Tag-scoped in v2. The managed policy can only pass a role named `EMR_EC2_DefaultRole`, so the inline policy lets it pass our custom EC2 role. Trust: `trust_emr_service.json`. |
| `shopstream-emr-ec2-role` (+ instance profile `shopstream-emr-ec2-profile`) | Spark driver and executors on the cluster nodes | `emr_ec2_instance_profile_policy.json` (trust: `trust_ec2.json`) | Read landing + code, read/write the lake, write logs, read one Snowflake secret, use the lake KMS key. |
| MWAA execution role, or the `shopstream-airflow` IAM user for local Airflow in Docker | Airflow tasks | `airflow_execution_role_policy.json` (+ the MWAA base policy) | Create/step/terminate EMR, `iam:PassRole` for **only** the two EMR roles, sense the landing bucket. |

Notes worth saying out loud in an interview:
- Airflow never sees data or Snowflake credentials. It only drives EMR. The cluster role reads the secret at runtime.
- `iam:PassRole` is scoped to the two EMR roles; otherwise Airflow could launch a cluster with an admin role.
- The landing bucket is read-only to the pipeline: the producer owns it. Bronze is the first place we write.
- Scoping `elasticmapreduce:*` actions further: add a condition on the `project=shopstream` tag (`aws:ResourceTag/project`).
- Snowflake side: a dedicated `ETL_READER` role with `USAGE` on the warehouse/database/schema and `SELECT` on the two tables, key-pair auth for the service user, and a network policy allowing only the NAT gateway's IP.
- v2 managed policies are tag-scoped: the subnet (and the VPC, so EMR can create its security groups) must carry `for-use-with-amazon-emr-managed-policies=true`, and so must the cluster (the DAG adds the tag).
