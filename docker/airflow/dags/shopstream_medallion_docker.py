"""
ShopStream medallion pipeline on the free Docker stack (docker/docker-compose.yml).

wait_for_orders -> package_code -> bronze -> silver -> gold

Same Spark code and the same layer order as the EMR DAG (airflow/dags/shopstream_medallion_emr.py).
What changes is only where things run:

  EMR DAG                                   this DAG
  ----------------------------------------  -------------------------------------------------
  S3KeySensor on the S3 landing bucket      S3KeySensor on SeaweedFS (S3 API, endpoint_url)
  create / terminate a transient cluster    nothing: spark-master + spark-worker are always up
  EmrAddStepsOperator + EmrStepSensor       BashOperator running spark-submit (blocks until the job ends)
  --deploy-mode cluster on YARN             --deploy-mode client on Spark standalone
  code zip uploaded to S3 by deploy script  package_code task zips src/medallion each run
  Snowflake connector                       PostgreSQL over Spark's JDBC source

Trigger it with a logical date that has sample data (2026-12-04, -05, -06), oldest first.
max_active_runs=1 keeps runs in order, because day 2 merges late updates into day 1.
"""
from __future__ import annotations

import os
import zipfile
from datetime import datetime, timedelta

try:  # Airflow 3
    from airflow.sdk import DAG
except ImportError:  # Airflow 2
    from airflow import DAG

from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor

try:
    from airflow.providers.standard.operators.bash import BashOperator
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:
    from airflow.operators.bash import BashOperator
    from airflow.operators.python import PythonOperator

# Why BashOperator and not SparkSubmitOperator: the Spark provider that still supports Spark 3.5
# (5.x) does not import on Airflow 3.4, and provider 6.x needs Spark 4. spark-submit is all
# SparkSubmitOperator runs under the hood anyway, and here you can read the exact command.

PROJECT = os.getenv("SHOPSTREAM_HOME", "/opt/shopstream")
SPARK_MASTER = os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077")
CODE_ZIP = "/tmp/shopstream/medallion.zip"
LANDING_BUCKET = os.getenv("LANDING_BUCKET", "shopstream-landing")

# Sized for a laptop: one executor with 2 cores and 1 GB, driver 768 MB.
SPARK_CONF = {
    "spark.driver.host": "airflow",          # executors call back to the driver in this container
    "spark.driver.bindAddress": "0.0.0.0",
    "spark.driver.memory": "768m",
    "spark.executor.memory": "1g",
    "spark.executor.cores": "2",
    "spark.cores.max": "2",
    "spark.ui.port": "4040",
}


def package_code() -> str:
    """Zip src/medallion so executors can import it (the EMR flow uploads the same zip to S3)."""
    os.makedirs(os.path.dirname(CODE_ZIP), exist_ok=True)
    src = os.path.join(PROJECT, "src")
    with zipfile.ZipFile(CODE_ZIP, "w", zipfile.ZIP_DEFLATED) as zf:
        for root, _, files in os.walk(os.path.join(src, "medallion")):
            for name in files:
                if name.endswith(".py"):
                    full = os.path.join(root, name)
                    zf.write(full, os.path.relpath(full, src))
    return CODE_ZIP


default_args = {
    "owner": "data-engineering",
    "retries": 0,                 # a demo should fail loudly; the EMR DAG uses retries=1
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="shopstream_medallion_docker",
    description="SeaweedFS(S3) + FX API + Postgres(Snowflake) -> bronze/silver/gold on Spark in Docker",
    start_date=datetime(2026, 12, 1),
    schedule=None,                # trigger by hand with a logical date that has sample data
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    dagrun_timeout=timedelta(hours=1),
    tags=["shopstream", "docker", "spark", "medallion"],
) as dag:

    wait_for_orders = S3KeySensor(
        task_id="wait_for_orders",
        aws_conn_id="s3_local",
        bucket_name=LANDING_BUCKET,
        bucket_key="orders/dt={{ ds }}/_SUCCESS",
        mode="reschedule",
        poke_interval=30,
        timeout=60 * 10,
    )

    package = PythonOperator(task_id="package_code", python_callable=package_code)

    conf_args = " ".join(f"--conf {k}={v}" for k, v in SPARK_CONF.items())
    previous = package
    for layer in ("bronze", "silver", "gold"):
        task = BashOperator(
            task_id=layer,
            bash_command=(
                f"spark-submit --master {SPARK_MASTER} --deploy-mode client "
                f"{conf_args} "
                f"--py-files {CODE_ZIP} "
                f"{PROJECT}/jobs/main.py --layer {layer} --run-date {{{{ ds }}}} "
                f"--env docker --config {PROJECT}/conf/pipeline.yaml"
            ),
            # main.py exits 1 on failure, which fails the task (like a FAILED EMR step).
        )
        previous >> task
        previous = task

    wait_for_orders >> package
