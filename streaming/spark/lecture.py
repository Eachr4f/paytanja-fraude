"""Lecture du topic `transactions`, event time et watermark (T20, cahier A2).

Les règles importent lire_transactions(). Lancé directement, ce fichier affiche le flux
en console pour la validation :
  docker compose exec spark spark-submit /opt/paytanja/streaming/spark/lecture.py
Variables d'environnement : KAFKA_BOOTSTRAP (obligatoire), TOPIC (transactions).
"""
import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

WATERMARK = "1 minute"   # justification : streaming/README.md

# contrats/transaction.md. fraude_injectee est volontairement absent : les règles ne
# peuvent donc pas le lire.
SCHEMA = StructType([
    StructField("tx_id", StringType()),
    StructField("carte_id", StringType()),
    StructField("montant", DoubleType()),
    StructField("ville", StringType()),
    StructField("commercant_id", StringType()),
    StructField("timestamp", StringType()),
])


def decoder(messages: DataFrame) -> DataFrame:
    """Messages Kafka (colonne `value`) -> colonnes du contrat + event_time, avec watermark."""
    return (messages
            .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("t"))
            .select("t.*")
            # try_ : en mode ANSI (défaut de Spark 4), une date illisible arrêterait le job.
            .withColumn("event_time", F.try_to_timestamp("timestamp"))
            .withWatermark("event_time", WATERMARK))


def lire_transactions(spark: SparkSession) -> DataFrame:
    """Flux des transactions. `latest` ne vaut qu'au premier démarrage d'un checkpoint."""
    messages = (spark.readStream.format("kafka")
                .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP"])
                .option("subscribe", os.environ.get("TOPIC", "transactions"))
                .option("startingOffsets", "latest")
                .load())
    return decoder(messages)


def main():
    spark = SparkSession.builder.appName("paytanja-lecture").getOrCreate()
    transactions = lire_transactions(spark)
    transactions.printSchema()
    # Console de validation : pas de checkpoint permanent, chaque lancement repart de la fin du topic.
    requete = (transactions.writeStream
               .format("console")
               .outputMode("append")
               .option("truncate", "false")
               .option("numRows", 5)
               .trigger(processingTime="5 seconds")
               .start())
    while not requete.awaitTermination(10):
        progres = requete.lastProgress
        if progres:
            print(f"watermark={progres['eventTime'].get('watermark')}", flush=True)


if __name__ == "__main__":
    main()
