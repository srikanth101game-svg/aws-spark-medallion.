-- PostgreSQL plays Snowflake's CRM schema in the Docker setup. Runs once, on the first start
-- (when the database volume is empty). Same tables and columns as infra/sql/snowflake_source_tables.sql.
CREATE SCHEMA IF NOT EXISTS crm;

-- No PRIMARY KEY on purpose: the sample CSVs hold change history (C-00001 appears twice, the
-- newer row has a later updated_at). Snowflake does not enforce primary keys either, so this
-- matches what the Snowflake tables hold. Silver keeps the latest row per key (SCD type 1).

CREATE TABLE IF NOT EXISTS crm.customers (
  customer_id   VARCHAR NOT NULL,
  full_name     VARCHAR,
  email         VARCHAR,
  country       VARCHAR(2),
  signup_date   DATE,
  loyalty_tier  VARCHAR,
  updated_at    TIMESTAMP
);

CREATE TABLE IF NOT EXISTS crm.products (
  product_id      VARCHAR NOT NULL,
  product_name    VARCHAR,
  category        VARCHAR,
  list_price_usd  NUMERIC(12,2),
  is_active       BOOLEAN,
  updated_at      TIMESTAMP
);

-- Sample data from the repo (sample_data/snowflake is mounted at /seed).
COPY crm.customers FROM '/seed/customers.csv' WITH (FORMAT csv, HEADER true);
COPY crm.products  FROM '/seed/products.csv'  WITH (FORMAT csv, HEADER true);

-- Read-only user for Spark, like ETL_READER in Snowflake.
CREATE ROLE etl_reader LOGIN PASSWORD 'etl_reader';
GRANT USAGE ON SCHEMA crm TO etl_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA crm TO etl_reader;
