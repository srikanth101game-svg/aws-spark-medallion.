"""Source 2: daily FX reference rates from a public REST API (Frankfurter, ECB data, no key).

The payload is tiny (one JSON document per day), so it is fetched on the Spark driver with
retries and exponential backoff, then stored verbatim in bronze. Parsing happens in silver,
so if the API changes its shape we still have the raw response to replay.

Gotcha worth mentioning in interviews: ECB publishes no rates on weekends/holidays. The API
then answers with the last business day's rates and a different `date`. We keep both the
requested date and the response date so silver can do an "as-of" join correctly.
"""
from __future__ import annotations

import json
import logging
import os
import time
import urllib.error
import urllib.request

from pyspark.sql import DataFrame, SparkSession

log = logging.getLogger("medallion.fx")


def fetch_fx_payload(base_url: str, run_date: str, base_currency: str, symbols: list[str],
                     timeout: int = 20, max_retries: int = 4, backoff: float = 2.0) -> str:
    targets = ",".join(s for s in symbols if s != base_currency)
    url = f"{base_url.rstrip('/')}/{run_date}?base={base_currency}&symbols={targets}"
    last_err: Exception | None = None
    for attempt in range(1, max_retries + 1):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "medallion-pipeline/1.0"})
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                body = resp.read().decode("utf-8")
                json.loads(body)  # fail fast on non-JSON (e.g. an HTML error page)
                log.info("FX API OK on attempt %d: %s", attempt, url)
                return body
        except urllib.error.HTTPError as err:
            # 4xx other than 429 will not fix itself; do not burn retries on it.
            if 400 <= err.code < 500 and err.code != 429:
                raise
            last_err = err
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as err:
            last_err = err
        sleep_for = backoff * (2 ** (attempt - 1))
        log.warning("FX API attempt %d/%d failed (%s); retrying in %.0fs", attempt, max_retries, last_err, sleep_for)
        time.sleep(sleep_for)
    raise RuntimeError(f"FX API failed after {max_retries} attempts: {last_err}")


def read_fx_from_file(sample_path: str, run_date: str) -> str:
    path = os.path.join(sample_path, f"fx_{run_date}.json")
    with open(path, encoding="utf-8") as fh:
        return fh.read()


def get_fx_bronze_df(spark: SparkSession, fx_cfg: dict, run_date: str, base_currency: str,
                     symbols: list[str]) -> DataFrame:
    if fx_cfg["mode"] == "api":
        payload = fetch_fx_payload(
            fx_cfg["base_url"], run_date, base_currency, symbols,
            timeout=int(fx_cfg.get("timeout_seconds", 20)),
            max_retries=int(fx_cfg.get("max_retries", 4)),
            backoff=float(fx_cfg.get("backoff_seconds", 2)),
        )
        source_ref = fx_cfg["base_url"]
    else:
        payload = read_fx_from_file(fx_cfg["sample_path"], run_date)
        source_ref = fx_cfg["sample_path"]

    return spark.createDataFrame(
        [(run_date, base_currency, payload, source_ref)],
        "requested_date string, base_currency string, payload string, source_ref string",
    )
