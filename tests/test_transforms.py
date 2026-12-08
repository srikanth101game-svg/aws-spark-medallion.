"""Unit tests for the pure transformation functions. Run: pytest -q"""
import json
from datetime import date
from decimal import Decimal

from pyspark.sql import functions as F

from medallion.ingestion.s3_orders import ORDER_EVENT_SCHEMA
from medallion.layers.gold import build_customer_ltv, build_daily_sales, build_fact_sales, build_top_products
from medallion.layers.silver import explode_lines, latest_order_state, parse_fx, parse_order_events, to_order_header

CURRENCIES = ["USD", "EUR"]


def event(order_id="O-1", event_id="E-1", ts="2026-12-04T10:00:00Z", status="PLACED", customer="C-1",
          currency="USD", items=None):
    return {
        "order_id": order_id, "event_id": event_id, "event_ts": ts, "event_type": "x",
        "order_ts": "2026-12-04T09:00:00Z", "status": status, "customer_id": customer,
        "currency": currency, "channel": "web", "shipping_country": "US",
        "items": items if items is not None else [{"product_id": "P-1", "quantity": "2", "unit_price": "10.50"}],
    }


def bronze_df(spark, events, raw_lines=()):
    lines = [json.dumps(e) for e in events] + list(raw_lines)
    rdd = spark.sparkContext.parallelize(lines)
    return (
        spark.read.schema(ORDER_EVENT_SCHEMA).option("columnNameOfCorruptRecord", "_corrupt_record").json(rdd)
        .withColumn("_source_file", F.lit("test.json"))
    )


def test_validation_routes_bad_rows_to_quarantine(spark):
    df = bronze_df(spark, [
        event(),
        event(order_id="O-2", customer=None),
        event(order_id="O-3", currency="XYZ"),
        event(order_id="O-4", items=[{"product_id": "P-1", "quantity": "-1", "unit_price": "5"}]),
        event(order_id="O-5", currency=" eur "),          # messy but valid after trim/upper
    ], raw_lines=['{"order_id": "O-6", "broken'])
    valid, rejected = parse_order_events(df, CURRENCIES)

    assert sorted(r.order_id for r in valid.collect()) == ["O-1", "O-5"]
    reasons = {r.reject_reason for r in rejected.collect()}
    assert reasons == {"missing_customer_id", "unsupported_currency", "invalid_item", "malformed_json"}


def test_latest_state_wins_and_duplicates_collapse(spark):
    df = bronze_df(spark, [
        event(event_id="E-1", ts="2026-12-04T10:00:00Z", status="PLACED"),
        event(event_id="E-1", ts="2026-12-04T10:00:00Z", status="PLACED"),   # duplicate delivery
        event(event_id="E-2", ts="2026-12-05T08:00:00Z", status="SHIPPED"),  # late update
    ])
    valid, _ = parse_order_events(df, CURRENCIES)
    latest = latest_order_state(valid).collect()
    assert len(latest) == 1 and latest[0].status == "SHIPPED"


def test_explode_lines_computes_amounts(spark):
    df = bronze_df(spark, [event(items=[
        {"product_id": "P-1", "quantity": "2", "unit_price": "10.50"},
        {"product_id": "P-2", "quantity": "1", "unit_price": "3.00"},
    ])])
    valid, _ = parse_order_events(df, CURRENCIES)
    lines = explode_lines(to_order_header(valid, "2026-12-04")).orderBy("line_number").collect()
    assert [(l.line_number, l.line_amount) for l in lines] == [(1, Decimal("21.00")), (2, Decimal("3.00"))]
    assert lines[0].order_date == date(2026, 12, 4)


def test_parse_fx_adds_base_currency_and_keeps_ecb_date(spark):
    payload = json.dumps({"amount": 1.0, "base": "USD", "date": "2026-12-04", "rates": {"EUR": 0.8}})
    bronze = spark.createDataFrame([("2026-12-05", payload)], "requested_date string, payload string")
    rows = {r.currency: r for r in parse_fx(bronze, "USD").collect()}
    assert rows["USD"].units_per_base == 1.0
    assert rows["EUR"].rate_date == date(2026, 12, 5) and rows["EUR"].ecb_date == date(2026, 12, 4)


def _fact(spark):
    df = bronze_df(spark, [
        event(order_id="O-1", currency="EUR", items=[{"product_id": "P-1", "quantity": "2", "unit_price": "8.00"}]),
        event(order_id="O-2", customer="C-2", items=[{"product_id": "P-1", "quantity": "1", "unit_price": "50"}]),
        event(order_id="O-3", status="CANCELLED"),
    ])
    valid, _ = parse_order_events(df, CURRENCIES)
    lines = explode_lines(to_order_header(valid, "2026-12-04"))
    fx = spark.createDataFrame([(date(2026, 12, 4), "EUR", 0.8), (date(2026, 12, 4), "USD", 1.0)],
                               "rate_date date, currency string, units_per_base double")
    products = spark.createDataFrame([("P-1", "Widget", "Home")], "product_id string, product_name string, category string")
    customers = spark.createDataFrame(
        [("C-1", "Ann", "US", date(2025, 1, 1), "PLUS")],
        "customer_id string, full_name string, country string, signup_date date, loyalty_tier string",
    )
    return build_fact_sales(lines, fx, products, customers, ["CANCELLED"]), customers


def test_fact_converts_to_usd_and_flags_cancelled(spark):
    fact, _ = _fact(spark)
    rows = {r.order_id: r for r in fact.collect()}
    assert rows["O-1"].line_amount_usd == Decimal("20.00")      # 16 EUR / 0.8
    assert rows["O-3"].is_revenue is False
    assert rows["O-2"].customer_loyalty_tier is None             # orphan customer kept, not dropped


def test_aggregates_exclude_cancelled(spark):
    fact, customers = _fact(spark)
    daily = build_daily_sales(fact).collect()[0]
    assert daily.orders == 2 and daily.revenue_usd == Decimal("70.00")
    top = build_top_products(fact, 5).collect()
    assert top[0].rank_in_category == 1
    ltv = {r.customer_id: r for r in build_customer_ltv(fact, customers, "2026-12-04",
                                                        {"platinum": 60, "gold": 30, "silver": 10}).collect()}
    assert ltv["C-1"].value_segment == "SILVER" and ltv["C-2"].value_segment == "GOLD"


def test_snowflake_query_full_then_incremental():
    from medallion.ingestion.snowflake_dims import _pem_body, build_query

    cfg = {"database": "SHOPSTREAM", "schema": "CRM", "tables": {"customers": "CUSTOMERS"},
           "incremental_lookback_days": 3}
    assert build_query(cfg, "customers", "2026-12-04", full_load=True) == "SELECT * FROM SHOPSTREAM.CRM.CUSTOMERS"
    inc = build_query(cfg, "customers", "2026-12-04")
    assert "UPDATED_AT >= '2026-12-01'" in inc and "UPDATED_AT < '2026-12-05'" in inc
    pem = "-----BEGIN PRIVATE KEY-----\nAAA\nBBB\n-----END PRIVATE KEY-----\n"
    assert _pem_body(pem) == "AAABBB"


def test_postgres_stand_in_query_and_docker_config(monkeypatch):
    """Docker mode: no database prefix (Postgres schema.table), same incremental filter."""
    from medallion.config import load_config
    from medallion.ingestion.snowflake_dims import build_query

    cfg = load_config("conf/pipeline.yaml", "docker")
    sf = cfg.snowflake
    assert sf["mode"] == "jdbc"
    assert build_query(sf, "products", "2026-12-04", full_load=True) == "SELECT * FROM crm.products"
    assert "UPDATED_AT >= '2026-12-01'" in build_query(sf, "products", "2026-12-04")
    assert cfg.paths["gold"] == "s3a://shopstream-lake/gold"
    assert cfg.spark["conf"]["spark.hadoop.fs.s3a.path.style.access"] == "true"
    monkeypatch.setenv("FX_MODE", "file")
    assert load_config("conf/pipeline.yaml", "docker").fx["mode"] == "file"
