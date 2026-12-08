#!/usr/bin/env bash
# Package the code and upload everything EMR needs to the artifacts bucket.
# In a real team this runs in CI (GitHub Actions / CodeBuild) on merge to main.
#   usage: ARTIFACTS_BUCKET=shopstream-artifacts-dev ./scripts/deploy_to_s3.sh
set -euo pipefail
cd "$(dirname "$0")/.."

: "${ARTIFACTS_BUCKET:?set ARTIFACTS_BUCKET}"
CODE="s3://${ARTIFACTS_BUCKET}/code/current"
BUILD=build
rm -rf "$BUILD" && mkdir -p "$BUILD"

# --py-files zip: the medallion package at the zip root so `import medallion` works on executors.
(cd src && zip -qr "../$BUILD/medallion.zip" medallion -x '*/__pycache__/*')

aws s3 cp "$BUILD/medallion.zip"        "$CODE/medallion.zip"
aws s3 cp jobs/main.py                  "$CODE/main.py"
aws s3 cp conf/pipeline.yaml            "$CODE/pipeline.yaml"
aws s3 cp infra/emr_bootstrap.sh        "$CODE/emr_bootstrap.sh"

# Snowflake connector jars, built for Spark 3.5 / Scala 2.12 (EMR 7.x). The JDBC version is the one the
# connector's POM on Maven Central depends on. Keep in sync with airflow/dags/shopstream_medallion_emr.py.
SPARK_SNOWFLAKE_VERSION=3.2.3-spark_3.5
SNOWFLAKE_JDBC_VERSION=4.0.2
JARS_DIR="$BUILD/jars"; mkdir -p "$JARS_DIR"
MAVEN=https://repo1.maven.org/maven2/net/snowflake
curl -sfL -o "$JARS_DIR/spark-snowflake_2.12-$SPARK_SNOWFLAKE_VERSION.jar" \
  "$MAVEN/spark-snowflake_2.12/$SPARK_SNOWFLAKE_VERSION/spark-snowflake_2.12-$SPARK_SNOWFLAKE_VERSION.jar"
curl -sfL -o "$JARS_DIR/snowflake-jdbc-$SNOWFLAKE_JDBC_VERSION.jar" \
  "$MAVEN/snowflake-jdbc/$SNOWFLAKE_JDBC_VERSION/snowflake-jdbc-$SNOWFLAKE_JDBC_VERSION.jar"
aws s3 cp --recursive "$JARS_DIR" "s3://${ARTIFACTS_BUCKET}/jars/"

echo "Deployed to $CODE"
