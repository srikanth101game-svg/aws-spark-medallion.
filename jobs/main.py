"""Single entry point for every layer. Same code runs locally, in the Docker stack and on EMR.

Local:
    PYTHONPATH=src python jobs/main.py --layer all --run-date 2026-12-01 --env local
Docker stack (from the Airflow DAG, client mode against the Spark container):
    spark-submit --master spark://spark-master:7077 --py-files medallion.zip \
        /opt/shopstream/jobs/main.py --layer bronze --run-date 2026-12-04 --env docker \
        --config /opt/shopstream/conf/pipeline.yaml
EMR (from an Airflow step):
    spark-submit --deploy-mode cluster --py-files s3://.../medallion.zip \
        --files s3://.../pipeline.yaml s3://.../main.py \
        --layer silver --run-date 2026-12-01 --env aws --config pipeline.yaml
"""
from __future__ import annotations

import argparse
import logging
import sys
from datetime import date

from medallion.config import load_config
from medallion.layers import bronze, gold, silver
from medallion.spark_utils import build_spark, setup_logging

LAYERS = {"bronze": bronze.run, "silver": silver.run, "gold": gold.run}


def parse_args(argv: list[str]) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="ShopStream medallion pipeline")
    p.add_argument("--layer", required=True, choices=[*LAYERS, "all"])
    p.add_argument("--run-date", required=True, type=lambda s: date.fromisoformat(s).isoformat(),
                   help="Logical date YYYY-MM-DD (Airflow's {{ ds }})")
    p.add_argument("--env", default="local", choices=["local", "docker", "aws"])
    p.add_argument("--config", default="conf/pipeline.yaml")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv if argv is not None else sys.argv[1:])
    setup_logging()
    log = logging.getLogger("medallion")
    cfg = load_config(args.config, args.env)
    spark = build_spark(cfg)
    try:
        layers = list(LAYERS) if args.layer == "all" else [args.layer]
        for layer in layers:
            log.info("=== %s | run_date=%s | env=%s ===", layer.upper(), args.run_date, args.env)
            LAYERS[layer](spark, cfg, args.run_date)
        return 0
    except Exception:
        # Non-zero exit makes the EMR step FAILED, which fails the Airflow EmrStepSensor.
        log.exception("Pipeline failed")
        return 1
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
