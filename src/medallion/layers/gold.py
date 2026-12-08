"""Gold: business-ready tables, written to S3 for Athena / Redshift Spectrum / BI.

fact_sales           order-line grain, enriched with USD amounts, product and customer attributes
agg_daily_sales      revenue, orders, units, AOV by order_date x country x channel
agg_top_products     top N products per category per day (window ranking)
customer_ltv         lifetime value and segment per customer (full recompute, small table)

Which days get rebuilt? Every order_date that silver touched in this run (`_silver_run_date
= run_date`). That way a late "CANCELLED" update for last week's order also corrects last
week's revenue, not just today's.
"""
from __future__ import annotations

import logging

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from medallion.config import PipelineConfig
from medallion.quality import CheckResult, check_min_rows, check_not_null, check_unique, enforce
from medallion.spark_utils import write_full, write_partitioned

log = logging.getLogger("medallion.gold")

USD = "decimal(14,2)"


# --------------------------------------------------------------------------- pure transforms
def build_fact_sales(lines: DataFrame, fx: DataFrame, products: DataFrame, customers: DataFrame,
                     non_revenue_statuses: list[str]) -> DataFrame:
    # fx and products are tiny: broadcast them so the big lines table is never shuffled for these joins.
    fx_sel = fx.select(F.col("rate_date").alias("order_date"), "currency", "units_per_base")
    prod_sel = products.select("product_id", "product_name", "category")
    cust_sel = customers.select("customer_id", F.col("loyalty_tier").alias("customer_loyalty_tier"))

    return (
        lines.join(F.broadcast(fx_sel), ["order_date", "currency"], "left")
        .join(F.broadcast(prod_sel), "product_id", "left")
        .join(cust_sel, "customer_id", "left")
        .withColumn("line_amount_usd", F.round(F.col("line_amount") / F.col("units_per_base"), 2).cast(USD))
        .withColumn("is_revenue", ~F.col("status").isin(non_revenue_statuses))
        .select(
            "order_id", "line_number", "order_date", "order_ts", "status", "is_revenue",
            "customer_id", "customer_loyalty_tier", "channel",
            F.col("shipping_country").alias("country"),
            "product_id", "product_name", "category",
            "quantity", "unit_price", "currency", "line_amount",
            F.col("units_per_base").alias("fx_units_per_usd"), "line_amount_usd",
        )
    )


def build_daily_sales(fact: DataFrame) -> DataFrame:
    rev = fact.filter("is_revenue")
    return (
        rev.groupBy("order_date", "country", "channel")
        .agg(
            F.countDistinct("order_id").alias("orders"),
            F.sum("quantity").alias("units"),
            F.sum("line_amount_usd").cast(USD).alias("revenue_usd"),
            F.countDistinct("customer_id").alias("customers"),
        )
        .withColumn("avg_order_value_usd", F.round(F.col("revenue_usd") / F.col("orders"), 2).cast(USD))
    )


def build_top_products(fact: DataFrame, top_n: int) -> DataFrame:
    per_product = (
        fact.filter("is_revenue")
        .groupBy("order_date", "category", "product_id", "product_name")
        .agg(F.sum("quantity").alias("units"), F.sum("line_amount_usd").cast(USD).alias("revenue_usd"))
    )
    w = Window.partitionBy("order_date", "category").orderBy(F.col("revenue_usd").desc(), F.col("product_id"))
    return per_product.withColumn("rank_in_category", F.dense_rank().over(w)).filter(F.col("rank_in_category") <= top_n)


def build_customer_ltv(fact_all: DataFrame, customers: DataFrame, run_date: str, segments: dict) -> DataFrame:
    per_order = (
        fact_all.filter("is_revenue")
        .groupBy("customer_id", "order_id", "order_date")
        .agg(F.sum("line_amount_usd").alias("order_usd"))
    )
    agg = per_order.groupBy("customer_id").agg(
        F.min("order_date").alias("first_order_date"),
        F.max("order_date").alias("last_order_date"),
        F.count("order_id").alias("lifetime_orders"),
        F.sum("order_usd").cast(USD).alias("lifetime_revenue_usd"),
    )
    seg = (
        F.when(F.col("lifetime_revenue_usd") >= segments["platinum"], "PLATINUM")
        .when(F.col("lifetime_revenue_usd") >= segments["gold"], "GOLD")
        .when(F.col("lifetime_revenue_usd") >= segments["silver"], "SILVER")
        .otherwise("BRONZE")
    )
    return (
        agg.join(customers.select("customer_id", "full_name", "country", "signup_date", "loyalty_tier"), "customer_id", "left")
        .withColumn("avg_order_value_usd", F.round(F.col("lifetime_revenue_usd") / F.col("lifetime_orders"), 2).cast(USD))
        .withColumn("days_since_last_order", F.datediff(F.lit(run_date).cast("date"), "last_order_date"))
        .withColumn("value_segment", seg)
        .withColumn("as_of_date", F.lit(run_date).cast("date"))
    )


# --------------------------------------------------------------------------- job
def run(spark: SparkSession, cfg: PipelineConfig, run_date: str) -> None:
    common = cfg.common
    results: list[CheckResult] = []

    orders = spark.read.parquet(cfg.path("silver", "orders"))
    affected = [r.order_date for r in orders.filter(F.col("_silver_run_date") == run_date)
                .select("order_date").distinct().collect()]
    log.info("Gold rebuilding order_dates: %s", sorted(str(d) for d in affected))
    if not affected:
        raise RuntimeError(f"Silver has no orders for run_date={run_date}; did silver run?")

    lines = spark.read.parquet(cfg.path("silver", "order_lines")).filter(F.col("order_date").isin(affected))
    fx = spark.read.parquet(cfg.path("silver", "fx_rates")).filter(F.col("rate_date").isin(affected))
    products = spark.read.parquet(cfg.path("silver", "products"))
    customers = spark.read.parquet(cfg.path("silver", "customers"))

    fact = build_fact_sales(lines, fx, products, customers, common["non_revenue_statuses"]).cache()
    results += [
        check_min_rows(fact, "gold.fact_sales", 1),
        check_unique(fact, "gold.fact_sales", ["order_id", "line_number"]),
        # A missing FX rate would silently drop revenue, so it is critical.
        check_not_null(fact, "gold.fact_sales", ["line_amount_usd"]),
        # Orphans (product/customer not yet in Snowflake) are kept but flagged as a warning.
        check_not_null(fact, "gold.fact_sales", ["category", "customer_loyalty_tier"], critical=False),
    ]
    # Fail before writing anything if critical checks fail.
    enforce(results, spark, cfg.paths["audit"], "gold_pre", run_date)

    write_partitioned(fact, cfg.path("gold", "fact_sales"), ["order_date"])
    write_partitioned(build_daily_sales(fact), cfg.path("gold", "agg_daily_sales"), ["order_date"])
    write_partitioned(build_top_products(fact, int(common["top_n_products"])), cfg.path("gold", "agg_top_products"), ["order_date"])

    fact_all = spark.read.parquet(cfg.path("gold", "fact_sales"))
    ltv = build_customer_ltv(fact_all, customers, run_date, common["ltv_segments"])
    write_full(ltv, cfg.path("gold", "customer_ltv"))

    enforce([check_unique(ltv, "gold.customer_ltv", ["customer_id"])], spark, cfg.paths["audit"], "gold", run_date)
    log.info("Gold done for %s", run_date)
