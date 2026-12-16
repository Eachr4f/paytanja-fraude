# Image Spark du projet : Spark 4.1 (stack du TP) + Iceberg 1.12 + connecteur Kafka.
# Sert aux traitements en continu (règles d'Achraf, ingestion Bronze de Soulaiman) et à
# l'écriture dans Cassandra (pilote Python cassandra-driver).
# Les jars sont intégrés à l'image : aucun téléchargement au lancement d'un job.
FROM apache/spark:4.1.4-java21-python3

ARG MAVEN=https://repo1.maven.org/maven2
ARG SPARK_VERSION=4.1.4
ARG ICEBERG_VERSION=1.12.0
ARG KAFKA_CLIENTS_VERSION=3.9.1
ARG COMMONS_POOL2_VERSION=2.12.1

USER root

# Iceberg (runtime Spark 4.1, Scala 2.13)
ADD --chmod=644 ${MAVEN}/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/${ICEBERG_VERSION}/iceberg-spark-runtime-4.1_2.13-${ICEBERG_VERSION}.jar /opt/spark/jars/
# Connecteur Kafka de Spark et ses dépendances (versions tirées du pom de spark-sql-kafka 4.1.4)
ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_2.13/${SPARK_VERSION}/spark-sql-kafka-0-10_2.13-${SPARK_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_2.13/${SPARK_VERSION}/spark-token-provider-kafka-0-10_2.13-${SPARK_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/commons/commons-pool2/${COMMONS_POOL2_VERSION}/commons-pool2-${COMMONS_POOL2_VERSION}.jar /opt/spark/jars/

# Pilote Cassandra (T30) : le connecteur spark-cassandra-connector n'existe pas pour Spark 4.
# pip est installé s'il manque dans l'image de base.
RUN python3 -m pip --version >/dev/null 2>&1 \
 || (apt-get update && apt-get install -y --no-install-recommends python3-pip && rm -rf /var/lib/apt/lists/*) \
 && python3 -m pip install --no-cache-dir cassandra-driver==3.29.3

# Dossier des données partagées (entrepôt Iceberg, checkpoints). Le volume nommé
# reprend ces droits à sa création : uid 185 (spark), groupe 0, écriture pour le groupe.
RUN mkdir -p /opt/paytanja-data/warehouse /opt/paytanja-data/checkpoints \
 && chown -R 185:0 /opt/paytanja-data && chmod -R 775 /opt/paytanja-data

ENV PATH="/opt/spark/bin:${PATH}" \
    SPARK_CONF_DIR=/opt/paytanja/infra/conf/spark

USER 185
WORKDIR /opt/paytanja
