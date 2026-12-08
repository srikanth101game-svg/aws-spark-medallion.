-- Expose the gold layer to Athena / BI. Run once; then MSCK REPAIR (or use partition projection).
-- Replace the bucket name. A Glue crawler is the alternative to hand-written DDL.
CREATE DATABASE IF NOT EXISTS shopstream_gold;

CREATE EXTERNAL TABLE IF NOT EXISTS shopstream_gold.agg_daily_sales (
  country              string,
  channel              string,
  orders               bigint,
  units                bigint,
  revenue_usd          decimal(14,2),
  customers            bigint,
  avg_order_value_usd  decimal(14,2)
)
PARTITIONED BY (order_date date)
STORED AS PARQUET
LOCATION 's3://shopstream-lake-dev/gold/agg_daily_sales/'
TBLPROPERTIES (
  'projection.enabled'='true',
  'projection.order_date.type'='date',
  'projection.order_date.format'='yyyy-MM-dd',
  'projection.order_date.range'='2026-01-01,NOW',
  'storage.location.template'='s3://shopstream-lake-dev/gold/agg_daily_sales/order_date=${order_date}/'
);

CREATE EXTERNAL TABLE IF NOT EXISTS shopstream_gold.customer_ltv (
  customer_id            string,
  first_order_date       date,
  last_order_date        date,
  lifetime_orders        bigint,
  lifetime_revenue_usd   decimal(14,2),
  full_name              string,
  country                string,
  signup_date            date,
  loyalty_tier           string,
  avg_order_value_usd    decimal(14,2),
  days_since_last_order  int,
  value_segment          string,
  as_of_date             date
)
STORED AS PARQUET
LOCATION 's3://shopstream-lake-dev/gold/customer_ltv/';

-- Example: revenue by country for the last 7 days
-- SELECT country, SUM(revenue_usd) FROM shopstream_gold.agg_daily_sales
-- WHERE order_date >= current_date - interval '7' day GROUP BY 1 ORDER BY 2 DESC;
