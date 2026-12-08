"""Source 1: order events dropped as JSON-lines files in S3 (landing/orders/dt=YYYY-MM-DD/).

Bronze keeps the data as raw as possible: the schema is declared (no costly inference over
thousands of files) but every field stays a string, and malformed lines are kept in
`_corrupt_record` instead of failing the job or being silently dropped.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType, StructField, StructType

ITEM_SCHEMA = StructType(
    [
        StructField("product_id", StringType()),
        StructField("quantity", StringType()),
        StructField("unit_price", StringType()),
    ]
)

ORDER_EVENT_SCHEMA = StructType(
    [
        StructField("order_id", StringType()),
        StructField("event_id", StringType()),
        StructField("event_ts", StringType()),
        StructField("event_type", StringType()),
        StructField("order_ts", StringType()),
        StructField("status", StringType()),
        StructField("customer_id", StringType()),
        StructField("currency", StringType()),
        StructField("channel", StringType()),
        StructField("shipping_country", StringType()),
        StructField("items", ArrayType(ITEM_SCHEMA)),
        StructField("_corrupt_record", StringType()),
    ]
)


def read_landing_orders(spark: SparkSession, landing_path: str, run_date: str) -> DataFrame:
    path = f"{landing_path.rstrip('/')}/dt={run_date}/"
    return (
        spark.read.schema(ORDER_EVENT_SCHEMA)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        # Spark 3.5 treats numbers in a string field as strings, which is what we want here.
        .json(path)
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )
