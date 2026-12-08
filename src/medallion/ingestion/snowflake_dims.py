"""Source 3: customer and product master data from Snowflake (the CRM/ERP warehouse).

On EMR we use the Snowflake Spark connector (jars passed with --jars) and pull credentials
from AWS Secrets Manager at runtime. Nothing secret lives in code, config or Airflow.

Incremental pattern: only rows with UPDATED_AT in the last N days are pulled, and the query
is pushed down to Snowflake so the filter runs in Snowflake, not after a full table scan.
Silver then merges the snapshots by key, keeping the newest version (SCD type 1).
The very first run (nothing in bronze yet) does a full load instead, otherwise rows that
have not changed recently would never reach the lake.

Locally, CSV exports in sample_data/snowflake stand in for the tables. In the free Docker
setup, PostgreSQL stands in for Snowflake (mode: jdbc) with the same incremental pushdown query,
read through Spark's built-in JDBC source.
"""
from __future__ import annotations

import json
import logging
import re
from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession

log = logging.getLogger("medallion.snowflake")

SNOWFLAKE_SOURCE = "net.snowflake.spark.snowflake"


def _get_secret(secret_id: str, region: str) -> dict:
    import boto3  # available on EMR nodes; imported lazily so local runs need no AWS SDK

    client = boto3.client("secretsmanager", region_name=region)
    return json.loads(client.get_secret_value(SecretId=secret_id)["SecretString"])


def _connector_options(sf_cfg: dict) -> dict:
    secret = _get_secret(sf_cfg["secret_id"], sf_cfg["region"])
    # Secret JSON shape: {"url": "xy12345.us-east-1.snowflakecomputing.com", "user": "...", "password": "..."}
    # Key-pair auth is better for service users: put "pem_private_key" in the secret instead of password.
    opts = {
        "sfURL": secret["url"],
        "sfUser": secret["user"],
        "sfDatabase": sf_cfg["database"],
        "sfSchema": sf_cfg["schema"],
        "sfWarehouse": sf_cfg["warehouse"],
        "sfRole": sf_cfg["role"],
    }
    if "pem_private_key" in secret:
        # The connector wants the bare base64 body of an unencrypted PKCS#8 key: no BEGIN/END lines, no newlines.
        opts["pem_private_key"] = _pem_body(secret["pem_private_key"])
    else:
        opts["sfPassword"] = secret["password"]
    return opts


def _pem_body(pem: str) -> str:
    body = re.sub(r"-----(BEGIN|END)[A-Z ]*PRIVATE KEY-----", "", pem)
    return re.sub(r"\s+", "", body)


def build_query(sf_cfg: dict, table_key: str, run_date: str, full_load: bool = False) -> str:
    prefix = ".".join(p for p in (sf_cfg.get("database"), sf_cfg["schema"]) if p)
    table = f"{prefix}.{sf_cfg['tables'][table_key]}"
    if full_load:
        return f"SELECT * FROM {table}"
    lookback = int(sf_cfg.get("incremental_lookback_days", 3))
    since = (date.fromisoformat(run_date) - timedelta(days=lookback)).isoformat()
    until = (date.fromisoformat(run_date) + timedelta(days=1)).isoformat()
    return f"SELECT * FROM {table} WHERE UPDATED_AT >= '{since}' AND UPDATED_AT < '{until}'"


def read_snowflake_table(spark: SparkSession, sf_cfg: dict, table_key: str, run_date: str,
                         full_load: bool = False) -> DataFrame:
    if sf_cfg["mode"] == "file":
        path = f"{sf_cfg['sample_path'].rstrip('/')}/{table_key}.csv"
        log.info("Reading local stand-in for Snowflake table %s: %s", table_key, path)
        return spark.read.option("header", True).csv(path)

    query = build_query(sf_cfg, table_key, run_date, full_load)
    if sf_cfg["mode"] == "jdbc":
        # Docker stand-in: PostgreSQL. `query` is pushed down, so the filter runs in the database.
        log.info("JDBC pushdown query (%s): %s", "full load" if full_load else "incremental", query)
        df = (spark.read.format("jdbc")
              .option("url", sf_cfg["jdbc_url"])
              .option("driver", sf_cfg.get("driver", "org.postgresql.Driver"))
              .option("user", sf_cfg["user"])
              .option("password", sf_cfg["password"])
              .option("query", query)
              .load())
        return df.toDF(*[c.lower() for c in df.columns])

    log.info("Snowflake pushdown query (%s): %s", "full load" if full_load else "incremental", query)
    df = spark.read.format(SNOWFLAKE_SOURCE).options(**_connector_options(sf_cfg)).option("query", query).load()
    # Snowflake returns UPPERCASE identifiers; normalise to match the rest of the lake.
    return df.toDF(*[c.lower() for c in df.columns])
