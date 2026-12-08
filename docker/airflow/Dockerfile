# Airflow + the Spark client. Tasks run spark-submit from here (client mode), so this image needs
# Java and the exact same PySpark/Python version as docker/spark/Dockerfile.
FROM apache/airflow:3.4.0-python3.11

USER root
COPY --from=eclipse-temurin:17.0.21.1_2-jre-noble /opt/java/openjdk /opt/java/openjdk
ADD https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar /opt/spark-jars/
ADD https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar /opt/spark-jars/
ADD https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.15/postgresql-42.7.15.jar /opt/spark-jars/
RUN chmod 644 /opt/spark-jars/*.jar
ENV JAVA_HOME=/opt/java/openjdk \
    PATH=/opt/java/openjdk/bin:$PATH \
    PYSPARK_PYTHON=python3

USER airflow
# Pinning apache-airflow stops pip from touching Airflow itself. No Spark provider: the DAG calls
# spark-submit directly (provider 5.x does not import on Airflow 3.4, 6.x needs Spark 4).
RUN pip install --no-cache-dir \
      "apache-airflow==3.4.0" \
      "pyspark==3.5.10" \
 && cp /opt/spark-jars/*.jar "$(python -c 'import os, pyspark; print(os.path.dirname(pyspark.__file__))')/jars/"
