"""Silver: typed, validated, de-duplicated, conformed data.

orders       one row per order, latest state (events are full-state snapshots of the order)
order_lines  one row per order line, exploded from orders
fx_rates     one row per (rate_date, currency)
customers    current version per customer_id (SCD type 1)
products     current version per product_id (SCD type 1)
quarantine   rows that failed validation, with the reasons, for replay or investigation

Late updates: an order created on day D can be updated (shipped, cancelled) on day D+n.
Silver partitions by order_date (creation date), so the D+n run must MERGE into partition D,
not overwrite it with just the one updated order. Plain Parquet has no MERGE, so we:
  read existing rows for the affected partitions -> union new rows -> keep latest per order
  -> write to a staging path -> overwrite only the affected partitions from staging.
Staging is needed because Spark is lazy: overwriting a path you are still reading from can
delete the input before it is read. (Iceberg/Delta/Hudi on EMR give you MERGE INTO instead.)
"""
from __future__ import annotations

import logging

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException

from medallion.config import PipelineConfig
from medallion.quality import (
    check_min_rows,
    check_not_null,
    check_reject_rate,
    check_unique,
    enforce,
)
from medallion.spark_utils import write_full, write_partitioned

log = logging.getLogger("medallion.silver")

MONEY = "decimal(12,2)"


# --------------------------------------------------------------------------- pure transforms
def _reasons(*rules: tuple[Column, str]) -> Column:
    """Collect every failed rule into one comma-separated string (empty string = valid)."""
    return F.concat_ws(",", *[F.when(cond, F.lit(name)) for cond, name in rules])


def parse_order_events(bronze_orders: DataFrame, supported_currencies: list[str]) -> tuple[DataFrame, DataFrame]:
    """Bronze order events -> (valid typed events, rejected events with reasons)."""
    malformed = bronze_orders.filter(F.col("_corrupt_record").isNotNull())

    typed = (
        bronze_orders.filter(F.col("_corrupt_record").isNull())
        .withColumn("event_ts", F.to_timestamp("event_ts"))
        .withColumn("order_ts", F.to_timestamp("order_ts"))
        .withColumn("currency", F.upper(F.trim("currency")))
        .withColumn("status", F.upper(F.trim("status")))
        .withColumn("shipping_country", F.upper(F.trim("shipping_country")))
        .withColumn(
            "items",
            F.transform(
                "items",
                lambda i: F.struct(
                    i["product_id"].alias("product_id"),
                    i["quantity"].cast("int").alias("quantity"),
                    i["unit_price"].cast(MONEY).alias("unit_price"),
                ),
            ),
        )
    )

    bad_item = F.exists(
        F.coalesce("items", F.array()),
        lambda i: i["product_id"].isNull() | i["quantity"].isNull() | (i["quantity"] <= 0)
        | i["unit_price"].isNull() | (i["unit_price"] < 0),
    )
    typed = typed.withColumn(
        "_reject_reason",
        _reasons(
            (F.col("order_id").isNull(), "missing_order_id"),
            (F.col("customer_id").isNull(), "missing_customer_id"),
            (F.col("event_ts").isNull() | F.col("order_ts").isNull(), "bad_timestamp"),
            (~F.col("currency").isin(supported_currencies) | F.col("currency").isNull(), "unsupported_currency"),
            (F.col("items").isNull() | (F.size("items") == 0), "no_items"),
            (bad_item, "invalid_item"),
        ),
    )

    valid = typed.filter(F.col("_reject_reason") == "").drop("_reject_reason", "_corrupt_record")
    rejected = typed.filter(F.col("_reject_reason") != "").select(
        F.to_json(F.struct(*[c for c in typed.columns if c not in ("_reject_reason", "_corrupt_record")])).alias("record"),
        F.col("_reject_reason").alias("reject_reason"),
        "_source_file",
    ).unionByName(
        malformed.select(
            F.col("_corrupt_record").alias("record"),
            F.lit("malformed_json").alias("reject_reason"),
            "_source_file",
        )
    )
    return valid, rejected


def latest_order_state(events: DataFrame) -> DataFrame:
    """Many events per order -> one row per order: the most recent event wins.
    Ties on event_ts are broken by `_priority` (new data beats existing) then event_id,
    so the result is deterministic and re-runs are idempotent."""
    if "_priority" not in events.columns:
        events = events.withColumn("_priority", F.lit(1))
    w = Window.partitionBy("order_id").orderBy(F.col("event_ts").desc(), F.col("_priority").desc(), F.col("event_id").desc())
    return events.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn", "_priority")


def to_order_header(events: DataFrame, run_date: str) -> DataFrame:
    return events.select(
        "order_id",
        "customer_id",
        "order_ts",
        F.to_date("order_ts").alias("order_date"),
        "event_ts",
        "event_id",
        "status",
        "currency",
        "channel",
        "shipping_country",
        "items",
        F.lit(run_date).cast("date").alias("_silver_run_date"),
    )


def explode_lines(orders: DataFrame) -> DataFrame:
    return orders.select(
        "order_id",
        "order_date",
        "order_ts",
        "customer_id",
        "status",
        "currency",
        "channel",
        "shipping_country",
        "_silver_run_date",
        F.posexplode("items").alias("pos", "item"),
    ).select(
        "order_id",
        (F.col("pos") + 1).alias("line_number"),
        "order_date",
        "order_ts",
        "customer_id",
        "status",
        "currency",
        "channel",
        "shipping_country",
        F.col("item.product_id").alias("product_id"),
        F.col("item.quantity").alias("quantity"),
        F.col("item.unit_price").alias("unit_price"),
        (F.col("item.quantity") * F.col("item.unit_price")).cast("decimal(14,2)").alias("line_amount"),
        "_silver_run_date",
    )


def parse_fx(bronze_fx: DataFrame, base_currency: str) -> DataFrame:
    payload_schema = "struct<amount:double, base:string, date:string, rates:map<string,double>>"
    parsed = bronze_fx.withColumn("p", F.from_json("payload", payload_schema))
    rates = parsed.select(
        F.to_date("requested_date").alias("rate_date"),
        F.to_date("p.date").alias("ecb_date"),   # differs from rate_date on weekends/holidays
        F.col("p.base").alias("base_currency"),
        F.explode("p.rates").alias("currency", "units_per_base"),
    )
    base_row = parsed.select(
        F.to_date("requested_date").alias("rate_date"),
        F.to_date("p.date").alias("ecb_date"),
        F.col("p.base").alias("base_currency"),
        F.lit(base_currency).alias("currency"),
        F.lit(1.0).alias("units_per_base"),
    )
    return rates.unionByName(base_row).dropDuplicates(["rate_date", "currency"])


def latest_by_key(df: DataFrame, key: str, ts_col: str = "updated_at") -> DataFrame:
    w = Window.partitionBy(key).orderBy(F.col(ts_col).desc(), F.col("_ingest_ts").desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def conform_customers(bronze: DataFrame) -> DataFrame:
    df = bronze.withColumn("updated_at", F.to_timestamp("updated_at"))
    return latest_by_key(df, "customer_id").select(
        "customer_id",
        F.initcap(F.trim("full_name")).alias("full_name"),
        F.lower(F.trim("email")).alias("email"),
        F.upper("country").alias("country"),
        F.to_date("signup_date").alias("signup_date"),
        F.upper("loyalty_tier").alias("loyalty_tier"),
        "updated_at",
    )


def conform_products(bronze: DataFrame) -> DataFrame:
    df = bronze.withColumn("updated_at", F.to_timestamp("updated_at"))
    return latest_by_key(df, "product_id").select(
        "product_id",
        F.trim("product_name").alias("product_name"),
        F.initcap("category").alias("category"),
        F.col("list_price_usd").cast(MONEY).alias("list_price_usd"),
        F.col("is_active").cast("boolean").alias("is_active"),
        "updated_at",
    )


# --------------------------------------------------------------------------- io helpers
def _read_if_exists(spark: SparkSession, path: str) -> DataFrame | None:
    try:
        return spark.read.parquet(path)
    except AnalysisException:
        return None


def merge_orders(spark: SparkSession, new_orders: DataFrame, target: str, staging: str) -> DataFrame:
    """Upsert new_orders into the order_date partitions they touch. Returns the merged rows."""
    affected = [r.order_date for r in new_orders.select("order_date").distinct().collect()]
    existing = _read_if_exists(spark, target)
    combined = new_orders.withColumn("_priority", F.lit(1))
    if existing is not None and affected:
        old = existing.filter(F.col("order_date").isin(affected)).withColumn("_priority", F.lit(0))
        combined = combined.unionByName(old)
    merged = latest_order_state(combined)

    merged.write.mode("overwrite").parquet(staging)
    staged = spark.read.parquet(staging)
    write_partitioned(staged, target, ["order_date"])
    return spark.read.parquet(target).filter(F.col("order_date").isin(affected))


# --------------------------------------------------------------------------- job
def run(spark: SparkSession, cfg: PipelineConfig, run_date: str) -> None:
    results = []
    common = cfg.common
    day = F.col("ingest_date") == run_date

    # ---- orders
    bronze_orders = spark.read.parquet(cfg.path("bronze", "orders")).filter(day)
    total_events = bronze_orders.count()
    valid_events, rejected = parse_order_events(bronze_orders, common["supported_currencies"])
    rejected = rejected.withColumn("_run_date", F.lit(run_date)).cache()
    n_rejected = rejected.count()
    write_partitioned(rejected.withColumn("run_date", F.lit(run_date)), cfg.path("quarantine", "orders"), ["run_date"])
    results.append(check_reject_rate(total_events, n_rejected, "silver.orders", max_rate=0.10))

    new_orders = to_order_header(latest_order_state(valid_events), run_date)
    staging = f"{cfg.paths['silver'].rstrip('/')}/_staging/orders/run_date={run_date}"
    orders = merge_orders(spark, new_orders, cfg.path("silver", "orders"), staging).cache()
    results.append(check_unique(orders, "silver.orders", ["order_id"]))
    results.append(check_not_null(orders, "silver.orders", ["order_id", "customer_id", "order_date"]))

    lines = explode_lines(orders)
    write_partitioned(lines, cfg.path("silver", "order_lines"), ["order_date"])

    # ---- fx
    bronze_fx = spark.read.parquet(cfg.path("bronze", "fx_rates")).filter(day)
    fx = parse_fx(bronze_fx, common["base_currency"]).cache()
    results.append(check_min_rows(fx, "silver.fx_rates", 2))
    results.append(check_unique(fx, "silver.fx_rates", ["rate_date", "currency"]))
    write_partitioned(fx, cfg.path("silver", "fx_rates"), ["rate_date"])

    # ---- dimensions: merge every bronze snapshot, keep latest per key (SCD1)
    customers = conform_customers(spark.read.parquet(cfg.path("bronze", "customers"))).cache()
    products = conform_products(spark.read.parquet(cfg.path("bronze", "products"))).cache()
    results += [
        check_unique(customers, "silver.customers", ["customer_id"]),
        check_unique(products, "silver.products", ["product_id"]),
        check_not_null(products, "silver.products", ["product_id", "category"]),
    ]
    write_full(customers, cfg.path("silver", "customers"))
    write_full(products, cfg.path("silver", "products"))

    enforce(results, spark, cfg.paths["audit"], "silver", run_date)
    log.info("Silver done for %s: %d events in, %d rejected", run_date, total_events, n_rejected)
