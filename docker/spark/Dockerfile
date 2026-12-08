# Spark master + worker image (the free stand-in for EMR).
# PySpark from pip ships the full Spark runtime, so the same image runs master, worker and spark-submit.
# Python 3.11 and PySpark 3.5.10 must match the Airflow image exactly: in client mode the driver runs
# in the Airflow container and the executors run here, and Spark refuses mismatched Python versions.
FROM python:3.11.18-slim-bookworm

# Java 17 (Spark 3.5 supports 8/11/17). Copied from the official Temurin image: no apt mirrors needed.
COPY --from=eclipse-temurin:17.0.21.1_2-jre-noble /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk \
    PATH=/opt/java/openjdk/bin:$PATH \
    PYSPARK_PYTHON=python3 \
    SPARK_WORKER_DIR=/tmp/spark-work

RUN pip install --no-cache-dir pyspark==3.5.10 pyyaml==6.0.3

# Extra jars: s3a (hadoop-aws must match the Hadoop 3.3.4 inside PySpark 3.5, and the AWS SDK
# bundle is the version hadoop-aws 3.3.4 was built against) + the PostgreSQL JDBC driver.
ADD https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar /opt/spark-jars/
ADD https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar /opt/spark-jars/
ADD https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.15/postgresql-42.7.15.jar /opt/spark-jars/
RUN cp /opt/spark-jars/*.jar "$(python -c 'import os, pyspark; print(os.path.dirname(pyspark.__file__))')/jars/"

WORKDIR /opt/spark-work
