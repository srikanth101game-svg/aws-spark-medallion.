"""Bronze: land all three sources as-is, plus lineage columns, partitioned by ingest_date.

Rules for bronze:
  * no business logic, no dropping rows (bad rows are kept and flagged later in silver)
  * append-only per day; re-running a day replaces only that day's partition (idempotent)
  * partition column is `ingest_date`, not `_run_date`: Spark/Hadoop treat paths that start
    with "_" or "." as hidden, so a `_run_date=...` folder would silently be skipped on read.
"""
from __future__ import annotations

import logging

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException

from medallion.config import PipelineConfig
from medallion.ingestion.api_fx_rates import get_fx_bronze_df
from medallion.ingestion.s3_orders import read_landing_orders
from medallion.ingestion.snowflake_dims import read_snowflake_table
from medallion.quality import check_min_rows, enforce
from medallion.spark_utils import add_audit_columns, new_run_id, write_partitioned

log = logging.getLogger("medallion.bronze")


def _has_data(spark: SparkSession, path: str) -> bool:
    try:
        return len(spark.read.parquet(path).limit(1).take(1)) > 0
    except AnalysisException:   # path does not exist yet
        return False


def run(spark: SparkSession, cfg: PipelineConfig, run_date: str) -> None:
    run_id = new_run_id("bronze", run_date)
    results = []

    # 1. S3 order events
    orders = read_landing_orders(spark, cfg.paths["landing_orders"], run_date)
    orders = add_audit_columns(orders, "s3_orders", run_date, run_id).withColumn("ingest_date", F.lit(run_date))
    orders.cache()
    results.append(check_min_rows(orders, "bronze.orders", 1))
    write_partitioned(orders, cfg.path("bronze", "orders"), ["ingest_date"])

    # 2. Web API FX rates
    fx = get_fx_bronze_df(
        spark, cfg.fx, run_date, cfg.common["base_currency"], cfg.common["supported_currencies"]
    )
    fx = add_audit_columns(fx, "fx_api", run_date, run_id).withColumn("ingest_date", F.lit(run_date))
    results.append(check_min_rows(fx, "bronze.fx_rates", 1))
    write_partitioned(fx, cfg.path("bronze", "fx_rates"), ["ingest_date"])

    # 3. Snowflake dimensions
    for table_key in ("customers", "products"):
        # First run ever: full load. Afterwards: incremental (only recently changed rows).
        full_load = not _has_data(spark, cfg.path("bronze", table_key))
        dim = read_snowflake_table(spark, cfg.snowflake, table_key, run_date, full_load=full_load)
        dim = dim.select([F.col(c).cast("string").alias(c) for c in dim.columns])  # bronze = strings
        dim = add_audit_columns(dim, f"snowflake_{table_key}", run_date, run_id).withColumn("ingest_date", F.lit(run_date))
        # Incremental pulls can legitimately be empty, so this check is a warning only.
        results.append(check_min_rows(dim, f"bronze.{table_key}", 1, critical=False))
        write_partitioned(dim, cfg.path("bronze", table_key), ["ingest_date"])

    orders.unpersist()
    enforce(results, spark, cfg.paths["audit"], "bronze", run_date)
    log.info("Bronze done for %s (run_id=%s)", run_date, run_id)
