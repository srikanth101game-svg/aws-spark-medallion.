"""
ShopStream medallion pipeline on transient EMR, orchestrated by Airflow (MWAA or self-hosted).

wait_for_orders -> create_emr_cluster -> bronze -> silver -> gold -> terminate_emr_cluster
                                                                  \-> pipeline_succeeded

Design choices (good interview talking points):
  * Transient cluster: created per run and always terminated (trigger_rule=ALL_DONE), so you
    pay only while jobs run. An idle-timeout auto-termination policy is a second safety net.
  * One EMR step per layer, each with its own sensor: failures are visible per layer in the
    Airflow UI and you can clear/retry from the failed layer.
  * Sensors use mode="reschedule" so a 20-minute Spark job does not hold an Airflow worker slot.
  * `pipeline_succeeded` exists so the DAG run is marked FAILED when a layer fails. Without it,
    the only leaf would be the terminate task, which succeeds, and the run would look green.
  * All dates come from {{ ds }}, so backfills and re-runs are deterministic and idempotent.

Tested against Airflow 3.4 + apache-airflow-providers-amazon 9.x (imports and DAG parse).
Works on Airflow 2.9+ too (falls back to `from airflow import DAG`).
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta

try:  # Airflow 3
    from airflow.sdk import DAG
except ImportError:  # Airflow 2
    from airflow import DAG

from airflow.providers.amazon.aws.operators.emr import (
    EmrAddStepsOperator,
    EmrCreateJobFlowOperator,
    EmrTerminateJobFlowOperator,
)
from airflow.providers.amazon.aws.sensors.emr import EmrStepSensor
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor

try:
    from airflow.providers.standard.operators.empty import EmptyOperator
except ImportError:
    from airflow.operators.empty import EmptyOperator

# ----------------------------------------------------------------------------- settings
# Set these as environment variables on the Airflow workers (MWAA: "Airflow configuration
# options" or a startup script). Defaults are placeholders: replace before deploying.
ENV = os.getenv("SHOPSTREAM_ENV", "dev")
REGION = os.getenv("AWS_REGION", "us-east-1")
ARTIFACTS_BUCKET = os.getenv("SHOPSTREAM_ARTIFACTS_BUCKET", f"shopstream-artifacts-{ENV}")
LANDING_BUCKET = os.getenv("SHOPSTREAM_LANDING_BUCKET", f"shopstream-landing-{ENV}")
LAKE_BUCKET = os.getenv("SHOPSTREAM_LAKE_BUCKET", f"shopstream-lake-{ENV}")
LOGS_BUCKET = os.getenv("SHOPSTREAM_LOGS_BUCKET", f"shopstream-logs-{ENV}")
# Needs outbound HTTPS (FX API + Snowflake). Production: private subnet + NAT gateway.
# Personal demo: a public subnet of the default VPC (no NAT cost). Tag the subnet, see docs/AWS_SETUP_WINDOWS.md.
SUBNET_ID = os.getenv("SHOPSTREAM_EMR_SUBNET_ID", "subnet-REPLACE_ME")
EMR_RELEASE = os.getenv("SHOPSTREAM_EMR_RELEASE", "emr-7.14.0")         # Spark 3.5.8; newest 7.x as of Dec 2026
INSTANCE_TYPE = os.getenv("SHOPSTREAM_EMR_INSTANCE_TYPE", "m6g.xlarge")
CORE_COUNT = int(os.getenv("SHOPSTREAM_EMR_CORE_COUNT", "2"))           # 1 is enough for the sample data
EC2_ROLE = os.getenv("SHOPSTREAM_EMR_EC2_PROFILE", "shopstream-emr-ec2-profile")
SERVICE_ROLE = os.getenv("SHOPSTREAM_EMR_SERVICE_ROLE", "shopstream-emr-service-role")
SNOWFLAKE_SECRET_ID = os.getenv("SHOPSTREAM_SNOWFLAKE_SECRET_ID", "shopstream/snowflake")
# "none" = run only when triggered by hand (handy for a demo account); default is daily 03:00 UTC.
_schedule = os.getenv("SHOPSTREAM_SCHEDULE", "0 3 * * *")
SCHEDULE = None if _schedule.strip().lower() in ("", "none") else _schedule

# Keep in sync with scripts/deploy_to_s3.sh / .ps1 (versions from the connector POM on Maven Central).
SPARK_SNOWFLAKE_VERSION = "3.2.3-spark_3.5"
SNOWFLAKE_JDBC_VERSION = "4.0.2"

CODE = f"s3://{ARTIFACTS_BUCKET}/code/current"
# Snowflake connector + JDBC driver, uploaded to S3 by scripts/deploy_to_s3.sh (no Maven access needed at runtime).
SNOWFLAKE_JARS = ",".join([
    f"s3://{ARTIFACTS_BUCKET}/jars/spark-snowflake_2.12-{SPARK_SNOWFLAKE_VERSION}.jar",
    f"s3://{ARTIFACTS_BUCKET}/jars/snowflake-jdbc-{SNOWFLAKE_JDBC_VERSION}.jar",
])

# Exported to the Spark driver/executors so conf/pipeline.yaml can expand ${LAKE_BUCKET} etc.
SPARK_ENV = {
    "LANDING_BUCKET": LANDING_BUCKET,
    "LAKE_BUCKET": LAKE_BUCKET,
    "SNOWFLAKE_SECRET_ID": SNOWFLAKE_SECRET_ID,
    "AWS_REGION": REGION,
}

JOB_FLOW_OVERRIDES = {
    "Name": f"shopstream-medallion-{ENV}-{{{{ ds_nodash }}}}",
    "ReleaseLabel": EMR_RELEASE,
    "Applications": [{"Name": "Spark"}, {"Name": "Hadoop"}],
    "LogUri": f"s3://{LOGS_BUCKET}/emr/",
    "Instances": {
        "InstanceGroups": [
            {"Name": "primary", "InstanceRole": "MASTER", "Market": "ON_DEMAND",
             "InstanceType": INSTANCE_TYPE, "InstanceCount": 1},
            # Core nodes on-demand (they hold HDFS/shuffle); scale out with SPOT task nodes if needed.
            {"Name": "core", "InstanceRole": "CORE", "Market": "ON_DEMAND",
             "InstanceType": INSTANCE_TYPE, "InstanceCount": CORE_COUNT},
        ],
        "Ec2SubnetId": SUBNET_ID,
        "KeepJobFlowAliveWhenNoSteps": True,     # Airflow adds steps after creation, then terminates
        "TerminationProtected": False,
    },
    "AutoTerminationPolicy": {"IdleTimeout": 3600},   # safety net if the terminate task never runs
    "BootstrapActions": [{
        "Name": "install-python-deps",
        "ScriptBootstrapAction": {"Path": f"{CODE}/emr_bootstrap.sh"},
    }],
    "Configurations": [
        {"Classification": "spark-defaults", "Properties": {
            "spark.sql.sources.partitionOverwriteMode": "dynamic",
            "spark.sql.adaptive.enabled": "true",
            "spark.dynamicAllocation.enabled": "true",
            "spark.yarn.maxAppAttempts": "1",   # let Airflow own retries, not YARN
        }},
        {"Classification": "spark-env", "Configurations": [
            {"Classification": "export", "Properties": SPARK_ENV},
        ]},
    ],
    "JobFlowRole": EC2_ROLE,
    "ServiceRole": SERVICE_ROLE,
    "VisibleToAllUsers": True,
    "Tags": [
        {"Key": "project", "Value": "shopstream"},
        {"Key": "env", "Value": ENV},
        {"Key": "owner", "Value": "data-engineering"},
        # Required when the service role uses AmazonEMRServicePolicy_v2 (the CLI does not add it for you).
        {"Key": "for-use-with-amazon-emr-managed-policies", "Value": "true"},
    ],
}


def spark_step(layer: str, extra_args: list[str] | None = None) -> list[dict]:
    """An EMR step that spark-submits jobs/main.py for one layer in cluster mode."""
    env_conf = []
    for k, v in SPARK_ENV.items():   # cluster mode: the driver runs in YARN, so pass env explicitly
        env_conf += ["--conf", f"spark.yarn.appMasterEnv.{k}={v}", "--conf", f"spark.executorEnv.{k}={v}"]
    return [{
        "Name": f"{layer}-{{{{ ds }}}}",
        "ActionOnFailure": "CONTINUE",   # the sensor fails the task; Airflow then terminates the cluster
        "HadoopJarStep": {
            "Jar": "command-runner.jar",
            "Args": [
                "spark-submit",
                "--deploy-mode", "cluster",
                "--name", f"shopstream-{layer}-{{{{ ds }}}}",
                *env_conf,
                *(extra_args or []),
                "--py-files", f"{CODE}/medallion.zip",
                "--files", f"{CODE}/pipeline.yaml",
                f"{CODE}/main.py",
                "--layer", layer,
                "--run-date", "{{ ds }}",
                "--env", "aws",
                "--config", "pipeline.yaml",
            ],
        },
    }]


CLUSTER_ID = "{{ ti.xcom_pull(task_ids='create_emr_cluster', key='return_value') }}"

default_args = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "aws_conn_id": "aws_default",
    "region_name": REGION,
}

with DAG(
    dag_id="shopstream_medallion_emr",
    description="S3 + FX API + Snowflake -> bronze/silver/gold on transient EMR -> S3",
    start_date=datetime(2026, 12, 1),
    schedule=SCHEDULE,              # 03:00 UTC daily (after the order export lands) unless SHOPSTREAM_SCHEDULE=none
    catchup=False,
    max_active_runs=1,               # runs touch overlapping silver partitions (late updates): keep them serial
    default_args=default_args,
    dagrun_timeout=timedelta(hours=3),
    tags=["shopstream", "emr", "spark", "medallion"],
) as dag:

    wait_for_orders = S3KeySensor(
        task_id="wait_for_orders",
        bucket_name=LANDING_BUCKET,
        bucket_key="orders/dt={{ ds }}/_SUCCESS",   # producer writes _SUCCESS after the last file
        mode="reschedule",
        poke_interval=300,
        timeout=60 * 60 * 2,
    )

    create_cluster = EmrCreateJobFlowOperator(
        task_id="create_emr_cluster",
        job_flow_overrides=JOB_FLOW_OVERRIDES,
        retries=0,                   # a retry here could leave two clusters running
    )

    terminate_cluster = EmrTerminateJobFlowOperator(
        task_id="terminate_emr_cluster",
        job_flow_id=CLUSTER_ID,
        trigger_rule="all_done",     # always runs, success or failure
    )

    pipeline_succeeded = EmptyOperator(task_id="pipeline_succeeded")

    previous = create_cluster
    for layer, extra in (
        ("bronze", ["--jars", SNOWFLAKE_JARS]),   # only bronze talks to Snowflake
        ("silver", None),
        ("gold", None),
    ):
        add = EmrAddStepsOperator(
            task_id=f"add_{layer}_step",
            job_flow_id=CLUSTER_ID,
            steps=spark_step(layer, extra),
            retries=0,
        )
        watch = EmrStepSensor(
            task_id=f"watch_{layer}_step",
            job_flow_id=CLUSTER_ID,
            step_id=f"{{{{ ti.xcom_pull(task_ids='add_{layer}_step', key='return_value')[0] }}}}",
            mode="reschedule",
            poke_interval=60,
            max_attempts=90,
            retries=0,               # a failed Spark step should fail fast, not be re-sensed
        )
        previous >> add >> watch
        previous = watch

    wait_for_orders >> create_cluster
    previous >> [terminate_cluster, pipeline_succeeded]
