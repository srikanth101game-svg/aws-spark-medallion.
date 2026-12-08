"""Lightweight data-quality checks.

Each check returns a result dict. Critical failures raise DataQualityError so the EMR step
fails, the Airflow sensor fails, and bad data never reaches the next layer.
Results are also written to the audit path as JSON for later inspection (e.g. via Athena).
"""
from __future__ import annotations

import json
import logging
from dataclasses import asdict, dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

log = logging.getLogger("medallion.quality")


class DataQualityError(Exception):
    pass


@dataclass
class CheckResult:
    table: str
    check: str
    passed: bool
    critical: bool
    detail: str


def check_min_rows(df: DataFrame, table: str, min_rows: int = 1, critical: bool = True) -> CheckResult:
    n = df.count()
    return CheckResult(table, f"min_rows>={min_rows}", n >= min_rows, critical, f"rows={n}")


def check_not_null(df: DataFrame, table: str, cols: list[str], critical: bool = True) -> CheckResult:
    exprs = [F.sum(F.col(c).isNull().cast("int")).alias(c) for c in cols]
    nulls = df.agg(*exprs).collect()[0].asDict()
    bad = {c: v for c, v in nulls.items() if v}
    return CheckResult(table, f"not_null{cols}", not bad, critical, f"nulls={bad or 0}")


def check_unique(df: DataFrame, table: str, cols: list[str], critical: bool = True) -> CheckResult:
    dupes = df.groupBy(*cols).count().filter("count > 1").count()
    return CheckResult(table, f"unique{cols}", dupes == 0, critical, f"duplicate_keys={dupes}")


def check_reject_rate(total: int, rejected: int, table: str, max_rate: float = 0.05) -> CheckResult:
    rate = (rejected / total) if total else 0.0
    return CheckResult(
        table, f"reject_rate<={max_rate:.0%}", rate <= max_rate, True, f"rejected={rejected}/{total} ({rate:.2%})"
    )


def enforce(results: list[CheckResult], spark: SparkSession, audit_path: str, layer: str, run_date: str) -> None:
    for r in results:
        status = "PASS" if r.passed else ("FAIL" if r.critical else "WARN")
        log.info("DQ %-5s %-18s %-36s %s", status, r.table, r.check, r.detail)

    rows = [json.dumps({**asdict(r), "layer": layer, "run_date": run_date}) for r in results]
    if rows:
        (
            spark.createDataFrame([(x,) for x in rows], "value string")
            .coalesce(1)
            .write.mode("overwrite")
            .text(f"{audit_path.rstrip('/')}/dq_results/layer={layer}/run_date={run_date}")
        )

    failed = [r for r in results if r.critical and not r.passed]
    if failed:
        raise DataQualityError("; ".join(f"{r.table}.{r.check}: {r.detail}" for r in failed))
