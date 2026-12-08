# ShopStream: a production-style AWS Spark data pipeline (medallion architecture)

[![Open in GitHub Codespaces](https://github.com/codespaces/badge.svg)](https://github.com/codespaces/new?hide_repo_select=true&ref=main&repo=1488380195)

![PySpark 3.5](https://img.shields.io/badge/PySpark-3.5-E25A1C?logo=apachespark&logoColor=white)
![Amazon EMR](https://img.shields.io/badge/Amazon_EMR-7.14-FF9900?logo=amazonwebservices&logoColor=white)
![Amazon S3](https://img.shields.io/badge/Amazon_S3-data_lake-569A31?logo=amazons3&logoColor=white)
![Apache Airflow 3](https://img.shields.io/badge/Airflow-3.4-017CEE?logo=apacheairflow&logoColor=white)
![Snowflake](https://img.shields.io/badge/Snowflake-source-29B5E8?logo=snowflake&logoColor=white)
![Python 3.11](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-free_local_stack-2496ED?logo=docker&logoColor=white)

A daily batch pipeline for a fictional e-commerce company, **ShopStream**. It pulls from **three
different sources** (JSON files in Amazon S3, a public REST API, and Snowflake), cleans and models the
data through **bronze, silver and gold layers with PySpark on Amazon EMR**, writes Parquet back to
**S3** for Athena and BI, and is orchestrated by **Apache Airflow**, which launches a transient EMR
cluster, runs one step per layer, and shuts the cluster down.

**Try it in your browser in one click:** press the *Open in GitHub Codespaces* button above, wait for
the editor, type `make demo`, and the whole stack (S3, Spark, Postgres as Snowflake, Airflow) runs and
prints the gold tables in about 15 minutes. Guide: [docs/CODESPACES.md](docs/CODESPACES.md).

## What this project shows

- **Multi-source ingestion:** S3 files with a declared schema and corrupt-record capture, a REST API
  with retries and backoff, and Snowflake through the Spark connector with an incremental pushdown query
  and credentials from AWS Secrets Manager.
- **Medallion modelling:** raw bronze with lineage columns, validated and deduplicated silver with a
  **quarantine** for bad rows, and gold fact and aggregate tables (daily sales, top products with
  `dense_rank`, customer lifetime value).
- **Real-world messiness handled on purpose:** duplicate events, malformed JSON, late-arriving updates
  merged into older partitions, unknown currencies, missing customers, weekend FX gaps.
- **Idempotent, re-runnable jobs:** dynamic partition overwrite, so re-running any day gives the same numbers.
- **Data quality gates:** checks in every layer stop a bad load *before* it is written and fail the Airflow task.
- **Cost-aware AWS design:** transient EMR cluster per run on Graviton nodes, terminated even when a step fails.
- **Runs three ways with one codebase:** local Spark, a free Docker stack that mirrors AWS, and real EMR.
- **Tested:** pytest unit tests on the transformations.

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        A[Order service<br/>JSON files in S3<br/>landing/orders/dt=YYYY-MM-DD]
        B[FX rates REST API<br/>Frankfurter / ECB]
        C[(Snowflake<br/>CRM.CUSTOMERS<br/>CRM.PRODUCTS)]
    end

    subgraph Airflow["Airflow DAG (daily 03:00 UTC)"]
        S[S3KeySensor<br/>_SUCCESS] --> CR[Create EMR cluster]
        CR --> BR[Step: bronze] --> SI[Step: silver] --> GO[Step: gold] --> T[Terminate cluster<br/>trigger_rule=all_done]
    end

    subgraph EMR["Transient EMR cluster (Spark 3.5)"]
        BZ[Bronze<br/>raw + lineage cols<br/>partitioned by ingest_date]
        SV[Silver<br/>typed, validated, deduped,<br/>late updates merged]
        GD[Gold<br/>fact + aggregates + LTV]
        Q[Quarantine<br/>rejected rows + reason]
    end

    A --> BZ
    B -->|driver HTTP call<br/>retry + backoff| BZ
    C -->|Spark connector<br/>pushdown query<br/>creds from Secrets Manager| BZ
    BZ --> SV --> GD
    SV --> Q
    GD --> O[(S3 gold<br/>Parquet)]
    O --> AT[Athena / BI]
    BR -.runs.-> BZ
    SI -.runs.-> SV
    GO -.runs.-> GD
```

Plain-text version (for a whiteboard):

```
 S3 landing (orders JSON) ─┐
 FX REST API ──────────────┼─► BRONZE ─► SILVER ─► GOLD ─► S3 (Parquet) ─► Athena / BI
 Snowflake (customers,     │   raw +      clean,     fact_sales,
            products) ─────┘   lineage    dedupe,    daily sales,
                                          merge      top products,
                                          late       customer LTV
                                          updates
                                             └──► quarantine (bad rows + reason)

 Airflow: S3KeySensor ─► create EMR ─► bronze step ─► silver step ─► gold step ─► terminate EMR
```

## Tech stack

| Area | Technology |
|---|---|
| Processing | PySpark 3.5 (DataFrame API, window functions, broadcast joins) |
| Compute | Amazon EMR 7.14 (transient cluster, Graviton `m6g.xlarge`) |
| Storage | Amazon S3 data lake, Parquet, partitioned by date |
| Orchestration | Apache Airflow 3.4 (S3KeySensor, EMR create / add steps / terminate operators) |
| Sources | S3 JSON files, Frankfurter FX REST API, Snowflake (spark-snowflake connector) |
| Security | IAM roles with least-privilege policies, AWS Secrets Manager, Snowflake key-pair auth |
| Query | Amazon Athena over the gold tables |
| Local / free mode | Docker Compose: SeaweedFS (S3 API), Spark standalone, PostgreSQL, Airflow |
| Dev environment | GitHub Codespaces dev container (Python 3.11, Java 17, Docker-in-Docker) |
| Testing | pytest, data-quality checks with an audit log |

## What each layer does

| Layer | Tables | Key logic |
|---|---|---|
| **Bronze** | `orders`, `fx_rates`, `customers`, `products` | Land data as-is. All strings, declared schema (no inference), malformed JSON kept in `_corrupt_record`. Adds `_source`, `_ingest_ts`, `_run_id`, `_source_file`. Partitioned by `ingest_date`. |
| **Silver** | `orders`, `order_lines`, `fx_rates`, `customers`, `products`, `quarantine/orders` | Cast types (decimal money, timestamps), trim/upper-case codes, validate (missing customer, bad currency, negative qty...) and send failures to quarantine with every reason. Dedupe events with a window (`row_number` over `order_id` by `event_ts`). **Merge late updates** into older `order_date` partitions. Dimensions merged across snapshots, latest per key (SCD1). |
| **Gold** | `fact_sales`, `agg_daily_sales`, `agg_top_products`, `customer_ltv` | Broadcast-join FX and products to convert to USD, flag cancelled orders as non-revenue, aggregate by day/country/channel, rank products per category with `dense_rank`, compute lifetime value and segments. Rebuilds every day that silver touched, so a late cancellation fixes last week's revenue too. |

Data quality checks run in every layer (row counts, not-null, uniqueness, reject rate). Critical
failures stop the job **before** writing, which fails the EMR step and the Airflow task. Results
are written to `audit/dq_results/` as JSON.

## The data (sample domain)

ShopStream sells in 8 countries and 7 currencies. The generator (`scripts/generate_sample_data.py`)
creates 3 days of orders (~400 a day) that are messy on purpose:

- duplicate events (at-least-once delivery), malformed JSON lines
- late updates: day-1 orders get SHIPPED/CANCELLED events on day 2 and 3
- null customer ids, negative quantities, unknown currency `XYZ`, `"  eur "` casing
- an orphan customer not yet in Snowflake
- a weekend date where the FX API returns Friday's rates

## How to run it

There are three ways, from zero setup to real AWS.

### 1. In your browser with GitHub Codespaces (free, nothing to install)

1. Click **[Open in GitHub Codespaces](https://github.com/codespaces/new?hide_repo_select=true&ref=main&repo=1488380195)** and choose the **4-core / 16 GB** machine.
2. When the editor has loaded, type in the terminal:
   ```bash
   make demo
   ```
   This builds and starts the stack, runs the Airflow DAG for the three sample days and prints the gold tables.
3. Open the **PORTS** tab to see the UIs: **8080** Airflow, **8081** Spark, **8888** S3 file browser (add `/buckets/` to the address).
4. When you are done, **stop the codespace** so it does not use your free hours.

Click-by-click guide for beginners: **[docs/CODESPACES.md](docs/CODESPACES.md)**.

Other commands inside the codespace:

| Command | What it does |
|---|---|
| `make up` | start the Docker stack only |
| `make gold` | print the gold tables again |
| `make rerun DAY=2026-12-05` | re-run one day in Airflow (shows idempotency) |
| `make test` | run the unit tests |
| `make run` | run the pipeline with plain local Spark (no Docker) |
| `make down` / `make reset` | stop the stack / stop it and delete its data |

### 2. Locally on your own machine

**Plain Spark (about 2 minutes).** Needs Python 3.11 and Java 17.
```bash
make setup && source .venv/bin/activate
make data        # generate sample data (already included)
make run         # bronze -> silver -> gold for 3 days, then prints the gold tables
make test        # 8 unit tests on the transformations and config
```

Or one layer for one day:
```bash
PYTHONPATH=src python jobs/main.py --layer silver --run-date 2026-12-05 --env local
```

Local mode reads the FX payloads from `sample_data/landing/fx/` and the Snowflake tables from
`sample_data/snowflake/*.csv`. Flip `fx.mode: api` in `conf/pipeline.yaml` to call the real API.

Verified results from the sample data: 3 days, 1,539 events in, 55 quarantined (3.6%), 1,131
revenue orders, ~$320K revenue. Re-running any day gives identical numbers (idempotent).

**Free Docker stack that mirrors AWS.** Needs Docker. On Linux or Mac: `make demo`. On Windows,
step by step: [docs/DOCKER_LOCAL_WINDOWS.md](docs/DOCKER_LOCAL_WINDOWS.md).

| AWS | Docker stand-in |
|---|---|
| S3 | SeaweedFS 4.57 (S3 API, `s3a://` with a custom endpoint) |
| EMR | Spark 3.5.10 standalone master + worker |
| MWAA / Airflow | Airflow 3.4.0, DAG `shopstream_medallion_docker` (S3KeySensor + spark-submit) |
| Snowflake | PostgreSQL 18.7 via Spark JDBC, same incremental pushdown query |
| Frankfurter API | the same API (or `FX_MODE=file` offline) |

### 3. On real AWS (S3 + EMR + Airflow)

Step-by-step for Windows (PowerShell, local Airflow in Docker, costs and teardown):
**[docs/AWS_SETUP_WINDOWS.md](docs/AWS_SETUP_WINDOWS.md)**. Production-shaped reference: [infra/AWS_SETUP.md](infra/AWS_SETUP.md).

In short:
1. Create buckets, IAM roles, the Snowflake secret and network.
2. `ARTIFACTS_BUCKET=... make deploy` (or `scripts\deploy_to_s3.ps1` on Windows).
3. Start Airflow (`airflow/docker-compose.yaml` locally, or MWAA) with the `SHOPSTREAM_*` environment variables.
4. Upload a day of orders to the landing bucket with a `_SUCCESS` file, and the DAG takes it from there.

## Repository layout

```
.devcontainer/                 GitHub Codespaces setup: Python 3.11, Java 17, Docker-in-Docker
conf/pipeline.yaml              one config, `local`, `docker` and `aws` sections, ${ENV} expansion
jobs/main.py                    entry point: --layer bronze|silver|gold|all --run-date --env
src/medallion/
  ingestion/s3_orders.py        source 1: S3 JSON with declared schema + corrupt record capture
  ingestion/api_fx_rates.py     source 2: REST API with retries/backoff
  ingestion/snowflake_dims.py   source 3: Snowflake connector, Secrets Manager, pushdown
  layers/bronze.py silver.py gold.py
  quality.py                    data-quality checks + audit log
  spark_utils.py                SparkSession, audit columns, idempotent writes
airflow/dags/shopstream_medallion_emr.py   transient EMR DAG
airflow/docker-compose.yaml                local Airflow (standalone) driving real EMR
docker/                         free Docker stack: compose file, Spark + Airflow images, Postgres seed,
                                SeaweedFS S3 config, bucket loader, DAG shopstream_medallion_docker
infra/                          IAM policies, bootstrap, Athena + Snowflake DDL, setup guide
scripts/                        docker_demo.sh (one-command demo), sample data, local run, deploy to S3 (.sh and .ps1), Snowflake key pair, show gold
tests/                          pytest unit tests for the transforms
docs/CODESPACES.md             run it in the browser with GitHub Codespaces, click by click
docs/INTERVIEW_QUESTIONS.md     questions this project lets you answer
docs/AWS_SETUP_WINDOWS.md       run it on real AWS from Windows, step by step
docs/DOCKER_LOCAL_WINDOWS.md    run it free in Docker on Windows, step by step
```

## Design decisions and trade-offs

- **Parquet, not Iceberg/Delta (yet).** Keeps local setup to plain PySpark. The cost is a
  hand-rolled merge for late updates (read affected partitions, union, dedupe, stage, overwrite).
  Iceberg on EMR would replace that with `MERGE INTO` and add time travel. This is the first upgrade.
- **Transient cluster per run.** Cheaper than an always-on cluster for a daily batch. EMR Serverless
  is the alternative if start-up time and cluster tuning are not worth managing.
- **API call on the Spark driver.** The payload is one small JSON a day, so distributing it is
  pointless. For a paginated API with millions of records, land it to S3 first (Lambda/Airflow task).
- **Dynamic partition overwrite** makes every write idempotent: re-running a day replaces only
  that day's partitions.
- **`max_active_runs=1`.** Runs can touch the same silver partitions (late updates), so they must not overlap.

## Versions (checked December 2026)

- EMR `emr-7.14.0` (Spark 3.5.8, PySpark on Python 3.11) on Graviton `m6g.xlarge` nodes. Override with `SHOPSTREAM_EMR_RELEASE`.
- Snowflake connector `spark-snowflake_2.12-3.2.3-spark_3.5` with `snowflake-jdbc-4.0.2` (the JDBC version its POM depends on).
- Airflow `3.4.0` (`apache/airflow:3.4.0` image, Amazon provider included).
- Frankfurter `https://api.frankfurter.dev/v1` (answered for 2026-12-04 at the time of writing).
- Order events are full-state snapshots (each event carries all items), so the latest event per order is the truth.
