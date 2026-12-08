"""Print the gold tables after a run.

Local run (from the project folder):  python scripts/show_gold.py
Docker stack:  docker compose exec airflow python /opt/shopstream/scripts/show_gold.py --env docker
"""
import argparse
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))
from medallion.config import load_config  # noqa: E402

p = argparse.ArgumentParser()
p.add_argument("--env", default="local", choices=["local", "docker"])
p.add_argument("--config", default=os.path.join(ROOT, "conf", "pipeline.yaml"))
args = p.parse_args()
cfg = load_config(args.config, args.env)

builder = SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false")
for key, value in cfg.spark.get("conf", {}).items():
    if key.startswith("spark.hadoop."):   # s3a settings for the docker stack
        builder = builder.config(key, value)
spark = builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

gold = cfg.paths["gold"].rstrip("/")
quarantine = cfg.paths["quarantine"].rstrip("/")

print("\nDaily revenue (USD)")
(spark.read.parquet(f"{gold}/agg_daily_sales").groupBy("order_date")
 .agg(F.sum("orders").alias("orders"), F.sum("revenue_usd").alias("revenue_usd"))
 .orderBy("order_date").show())

print("Top country/channel by revenue")
spark.read.parquet(f"{gold}/agg_daily_sales").orderBy(F.desc("revenue_usd")).show(5)

print("Top 3 products per category, latest day")
top = spark.read.parquet(f"{gold}/agg_top_products")
latest = top.agg(F.max("order_date")).first()[0]
top.filter((F.col("order_date") == latest) & (F.col("rank_in_category") <= 3)).orderBy("category", "rank_in_category").show(20)

print("Customer value segments")
spark.read.parquet(f"{gold}/customer_ltv").groupBy("value_segment").agg(
    F.count("*").alias("customers"), F.round(F.avg("lifetime_revenue_usd"), 2).alias("avg_ltv_usd")
).orderBy(F.desc("avg_ltv_usd")).show()

print("Quarantined rows by reason")
spark.read.parquet(f"{quarantine}/orders").groupBy("run_date", "reject_reason").count().orderBy("run_date").show(truncate=False)
spark.stop()
