"""SparkSession factory, audit columns and write helpers shared by every layer."""
from __future__ import annotations

import logging
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from medallion.config import PipelineConfig

log = logging.getLogger("medallion")


def setup_logging(level: str = "INFO") -> None:
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )


def build_spark(cfg: PipelineConfig) -> SparkSession:
    builder = SparkSession.builder.appName(cfg.spark.get("app_name", cfg.project))
    if cfg.spark.get("master"):
        # Local only. On EMR, YARN is set by spark-submit and must not be overridden.
        builder = builder.master(cfg.spark["master"])
    for key, value in cfg.spark.get("conf", {}).items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def add_audit_columns(df: DataFrame, source: str, run_date: str, run_id: str) -> DataFrame:
    """Lineage columns every bronze row carries."""
    return (
        df.withColumn("_source", F.lit(source))
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_run_date", F.lit(run_date).cast("date"))
        .withColumn("_run_id", F.lit(run_id))
    )


def write_partitioned(df: DataFrame, path: str, partition_cols: list[str], fmt: str = "parquet") -> None:
    """Idempotent write: with partitionOverwriteMode=dynamic, only the partitions present in
    `df` are replaced, so re-running a day never duplicates or wipes other days."""
    log.info("Writing %s partitioned by %s", path, partition_cols)
    df.write.mode("overwrite").partitionBy(*partition_cols).format(fmt).save(path)


def write_full(df: DataFrame, path: str, fmt: str = "parquet") -> None:
    """Full overwrite, for small current-state tables (dimensions, LTV)."""
    log.info("Writing %s (full overwrite)", path)
    df.write.mode("overwrite").format(fmt).save(path)


def new_run_id(layer: str, run_date: str) -> str:
    return f"{layer}-{run_date}-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')}"
