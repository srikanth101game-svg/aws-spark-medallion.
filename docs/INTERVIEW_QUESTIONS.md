# Interview questions this project lets you answer

Each answer points at the file where you did it, so you can say "in my project I..." with specifics.

## Walk me through the project (the 2-minute version)
"Daily batch pipeline for an e-commerce company. Three sources: order events as JSON files in S3,
FX rates from a REST API, and customer and product master data from Snowflake. Airflow waits for
the day's files, spins up a transient EMR cluster, and runs three Spark steps: bronze lands raw data
with lineage columns, silver cleans, validates, dedupes and merges late updates, gold builds a sales
fact table, daily aggregates, product rankings and customer lifetime value in USD. Output is Parquet
in S3, queried with Athena. Bad rows go to a quarantine table with reasons, data-quality checks stop
the pipeline before bad data is published, and every run is idempotent so re-runs and backfills are safe."

## Architecture and medallion
1. **Why bronze/silver/gold? What goes in each?** Bronze = replayable raw copy, silver = trusted
   conformed data, gold = business aggregates. You can rebuild silver/gold from bronze if logic changes.
2. **Why keep bronze as strings?** A type change upstream would otherwise fail ingestion and lose data;
   casting happens in silver where failures go to quarantine. (`ingestion/s3_orders.py`)
3. **Why is the partition column `ingest_date` and not `_run_date`?** Spark/Hadoop skip paths starting
   with `_` or `.`, so the data would silently disappear on read. (`layers/bronze.py`)
4. **How would you add a fourth source?** New module in `ingestion/`, a bronze write, a silver conform function.

## Spark
5. **How do you deduplicate?** `row_number()` over `partitionBy(order_id).orderBy(event_ts desc, ...)`,
   keep rank 1, with deterministic tie-breakers. Why not `dropDuplicates`? It keeps an arbitrary row. (`silver.latest_order_state`)
6. **Broadcast join: when and why?** FX and products are tiny; broadcasting avoids shuffling the big
   lines table. Default auto-broadcast threshold is 10 MB (`spark.sql.autoBroadcastJoinThreshold`). (`gold.build_fact_sales`)
7. **What is data skew and how would you handle it here?** e.g. one huge marketplace seller or the US
   dominating. AQE skew join (`spark.sql.adaptive.skewJoin.enabled`, on in config), salting, or broadcast.
8. **`repartition` vs `coalesce`?** Shuffle vs no shuffle; used `coalesce(1)` for the tiny DQ JSON. (`quality.py`)
9. **Narrow vs wide transformations / what triggers a shuffle?** `groupBy`, window, join (non-broadcast).
10. **Why `cache()` the fact table?** It is reused by DQ checks and three writes; without it Spark recomputes the joins each time.
11. **Schema inference vs declared schema?** Inference reads the data twice and can guess differently per day. Declared = fast and stable.
12. **How do you handle corrupt records?** PERMISSIVE mode + `columnNameOfCorruptRecord`, then route to quarantine.
13. **Why decimal for money?** Doubles give rounding errors in sums.
14. **Small files problem?** Many small Parquet files slow reads; fix with `coalesce`/`repartition` by partition column before writing, AQE coalescing, or compaction (Iceberg `rewrite_data_files`).
15. **Explain AQE.** Re-optimises at runtime from shuffle stats: coalesces partitions, switches to broadcast, splits skewed partitions.

## Incremental loads, idempotency, late data
16. **What happens if you run the same day twice?** Dynamic partition overwrite replaces only that
    day's partitions, so results are identical. (Verified: re-ran a day, same numbers.)
17. **How do you handle late-arriving updates?** Silver merges new events into the existing
    `order_date` partitions (read, union, latest wins, stage, overwrite) and gold rebuilds every
    `order_date` that silver touched. (`silver.merge_orders`, `gold.run`)
18. **Why write to staging before overwriting?** Spark is lazy; overwriting a path you are reading can delete the input before it is read.
19. **How would Iceberg/Delta change this?** `MERGE INTO`, ACID commits, time travel, schema evolution, no staging hack.
20. **How do you pull incrementally from Snowflake?** Watermark on `UPDATED_AT` with a lookback window,
    pushed down as a query, and merge by key in silver. Why a lookback? To catch rows committed late. (`snowflake_dims.py`)
21. **SCD type 1 vs type 2?** We overwrite (type 1). Type 2 keeps history with `valid_from/valid_to/is_current`. Know how to write it.
22. **How do you backfill a month?** Airflow `dags backfill` / clear runs; each run is idempotent; `max_active_runs=1` keeps late-update merges in order.

## Airflow and EMR
23. **Walk me through the DAG.** S3KeySensor on `_SUCCESS` → create cluster → add step / step sensor per layer → terminate.
24. **How do you make sure the cluster is always terminated?** `trigger_rule=all_done` on terminate, plus an EMR idle auto-termination policy as a safety net.
25. **If a step fails, does the DAG show failed?** Yes, because of the `pipeline_succeeded` leaf task; without it the green terminate task would make the run look successful.
26. **Why `mode="reschedule"` on sensors?** Frees the worker slot between pokes.
27. **Why no retries on create cluster?** A retry after a timeout could launch a second cluster.
28. **Client vs cluster deploy mode?** Cluster mode runs the driver on YARN, so the step does not depend on the primary node's driver process. Env vars and `--files` must then be passed explicitly.
29. **How does code get to EMR?** CI zips the package for `--py-files`; `main.py`, config and jars go to S3. Bootstrap installs pyyaml.
30. **Transient EMR vs long-running vs EMR Serverless vs Glue?** Cost, start-up time, control over tuning, and team skills.
31. **How do you size the cluster?** Data volume, executor memory/cores (e.g. 5 cores per executor), dynamic allocation, Spot for task nodes only.

## AWS, security, cost
32. **How are Snowflake credentials handled?** Secrets Manager, read at runtime by the EMR role. Never in code, config, or Airflow.
33. **What IAM roles exist and why?** EMR service role, EMR EC2 role (data access), Airflow role (EMR control and `iam:PassRole` scoped to the two EMR roles). (`infra/iam/`)
34. **Why a private subnet + NAT + S3 gateway endpoint?** Outbound API/Snowflake access, no public IPs, and S3 traffic avoids NAT charges.
35. **How do analysts query gold?** Athena external tables with partition projection. (`infra/sql/athena_gold_tables.sql`)
36. **How would you cut cost?** Graviton instances, Spot task nodes, transient clusters, S3 lifecycle rules, Parquet + partition pruning.

## Data quality and operations
37. **What DQ checks do you run and what happens on failure?** Row counts, not-null, uniqueness, reject rate, FX coverage. Critical failure → exception → step fails → Airflow alerts. Warnings (orphan customers) are logged. (`quality.py`)
38. **What if the FX API is down?** Retries with exponential backoff, no retry on 4xx, then fail the run. Alternative: fall back to the last known rate and flag it.
39. **Why does the FX table keep `ecb_date` and `rate_date`?** Weekends/holidays return the previous business day's rates; we join on the order date but keep the real rate date for audit.
40. **How do you test Spark code?** Pure transform functions + pytest with a local SparkSession. (`tests/test_transforms.py`)
41. **How would you monitor this in production?** Airflow failure callbacks to Slack/SNS, SLAs, CloudWatch on EMR, DQ results in Athena, row-count trends.

## Stretch questions (be ready to talk about, not built)
- Convert silver/gold to Apache Iceberg tables in the Glue catalog.
- Streaming version: Kinesis/MSK → Spark Structured Streaming with watermarks.
- Data contracts with the order service team; schema registry.
- Lineage with OpenLineage (the Amazon provider can emit it).
- CI/CD: GitHub Actions running `pytest` and DAG parse checks, then `deploy_to_s3.sh`.
