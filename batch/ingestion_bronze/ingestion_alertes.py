"""Ingestion des alertes dans Bronze, sans doublon (T25, cahier B2 bis).

  docker compose exec spark spark-submit /opt/paytanja/batch/ingestion_bronze/ingestion_alertes.py
Prérequis : tables créées (batch/iceberg/creer_tables.py) et topic `alertes` existant.
Variables d'environnement : KAFKA_BOOTSTRAP (obligatoire), TOPIC_ALERTES (alertes),
  CHECKPOINT_DIR (/opt/paytanja-data/checkpoints/bronze_alertes).

Le topic est publié « au moins une fois » (contrats/alerte.md) : une alerte peut arriver
plusieurs fois. Le MERGE sur (tx_id, regle) n'en garde qu'une. Un même paiement peut avoir
plusieurs alertes justes, une par règle : elles sont toutes gardées.
"""
import os
import sys

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ingestion_transactions import fusionner

TABLE = "lakehouse.bronze.alertes"
CLE = ["tx_id", "regle"]
SCHEMA = "tx_id string, regle string, score double, timestamp_alerte string"   # contrats/alerte.md


def decoder(messages: DataFrame) -> DataFrame:
    """Messages Kafka -> colonnes du contrat. timestamp_alerte devient une date (nulle si illisible)."""
    return (messages
            .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("a"))
            .select("a.tx_id", "a.regle", "a.score",
                    # try_ : en mode ANSI (défaut de Spark 4), une date illisible arrêterait le job.
                    F.try_to_timestamp("a.timestamp_alerte").alias("timestamp_alerte")))


def traiter(lot: DataFrame, lot_id: int):
    """Un micro-batch. Sans tx_id ou sans regle, une alerte ne peut pas être dédoublonnée : écartée."""
    lot = lot.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        lues = lot.count()
        valides = lot.where("tx_id IS NOT NULL AND regle IS NOT NULL")
        fusionner(valides, TABLE, CLE)
        ecartees = lues - valides.count()
        print(f"lot={lot_id} lues={lues} sans_cle={ecartees}",
              file=sys.stderr if ecartees else sys.stdout, flush=True)
    finally:
        lot.unpersist()


def main():
    spark = SparkSession.builder.appName("paytanja-bronze-alertes").getOrCreate()
    messages = (spark.readStream.format("kafka")
                .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP"])
                .option("subscribe", os.environ.get("TOPIC_ALERTES", "alertes"))
                .option("startingOffsets", "earliest")   # premier démarrage : tout l'historique
                .option("maxOffsetsPerTrigger", 50000)
                .load())
    (decoder(messages).writeStream
     .foreachBatch(traiter)
     .option("checkpointLocation",
             os.environ.get("CHECKPOINT_DIR", "/opt/paytanja-data/checkpoints/bronze_alertes"))
     .trigger(processingTime="10 seconds")
     .start()
     .awaitTermination())


if __name__ == "__main__":
    main()
