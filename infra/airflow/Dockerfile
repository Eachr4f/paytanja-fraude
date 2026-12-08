# Image Airflow du projet : Airflow 3.4 + Java 21 + PySpark 4.1.4 avec les mêmes jars
# que l'image Spark. Les tâches du DAG lancent spark-submit en mode local dans ce conteneur
# et lisent / écrivent le même entrepôt Iceberg que les traitements en continu.
FROM apache/airflow:3.4.0-python3.12

ARG MAVEN=https://repo1.maven.org/maven2
ARG SPARK_VERSION=4.1.4
ARG ICEBERG_VERSION=1.12.0
ARG KAFKA_CLIENTS_VERSION=3.9.1
ARG COMMONS_POOL2_VERSION=2.12.1

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-21-jre-headless \
 && rm -rf /var/lib/apt/lists/* \
 && ln -s "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /opt/java \
 && mkdir -p /opt/paytanja-data/warehouse /opt/paytanja-data/checkpoints \
 && chown -R 185:0 /opt/paytanja-data && chmod -R 775 /opt/paytanja-data

USER airflow
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" "pyspark==${SPARK_VERSION}"

# Jars : mêmes versions que infra/spark/Dockerfile
ADD --chmod=644 ${MAVEN}/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/${ICEBERG_VERSION}/iceberg-spark-runtime-4.1_2.13-${ICEBERG_VERSION}.jar /opt/extra-jars/
ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_2.13/${SPARK_VERSION}/spark-sql-kafka-0-10_2.13-${SPARK_VERSION}.jar /opt/extra-jars/
ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_2.13/${SPARK_VERSION}/spark-token-provider-kafka-0-10_2.13-${SPARK_VERSION}.jar /opt/extra-jars/
ADD --chmod=644 ${MAVEN}/org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar /opt/extra-jars/
ADD --chmod=644 ${MAVEN}/org/apache/commons/commons-pool2/${COMMONS_POOL2_VERSION}/commons-pool2-${COMMONS_POOL2_VERSION}.jar /opt/extra-jars/
USER root
RUN cp /opt/extra-jars/*.jar "$(python -c 'import os, pyspark; print(os.path.dirname(pyspark.__file__))')/jars/" \
 && rm -rf /opt/extra-jars
USER airflow

ENV JAVA_HOME=/opt/java \
    SPARK_CONF_DIR=/opt/paytanja/infra/conf/spark
