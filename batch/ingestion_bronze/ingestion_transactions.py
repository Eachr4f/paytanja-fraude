"""Ingestion des transactions dans Bronze, sans doublon (T14, cahier B2).

  docker compose exec spark spark-submit /opt/paytanja/batch/ingestion_bronze/ingestion_transactions.py
Prérequis : tables créées (batch/iceberg/creer_tables.py) et topic `transactions` existant.
Variables d'environnement : KAFKA_BOOTSTRAP (obligatoire), TOPIC (transactions),
  CHECKPOINT_DIR (/opt/paytanja-data/checkpoints/bronze_transactions).

Deux protections complémentaires :
- le checkpoint retient les positions lues dans Kafka : après un arrêt, rien n'est perdu ;
- le MERGE sur tx_id ignore les lignes déjà présentes : un micro-batch rejoué n'ajoute rien.
"""
import os
import sys

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

TABLE = "lakehouse.bronze.transactions"
# contrats/transaction.md. timestamp reste en texte : Silver fera le typage.
SCHEMA = ("tx_id string, carte_id string, montant double, ville string, "
          "commercant_id string, timestamp string, fraude_injectee string")


def decoder(messages: DataFrame) -> DataFrame:
    """Messages Kafka (colonne `value`) -> colonnes du contrat. Un champ illisible devient nul."""
    return (messages
            .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("t"))
            .select("t.*"))


def fusionner(lot: DataFrame, table: str, cle: list):
    """Ajoute à la table les lignes du lot dont la clé n'y est pas encore."""
    # dropDuplicates : le MERGE insérerait les deux lignes si un même lot contient deux fois la clé.
    (lot.withColumn("ingested_at", F.current_timestamp())
     .dropDuplicates(cle)
     .createOrReplaceTempView("source"))
    condition = " AND ".join(f"t.{c} = s.{c}" for c in cle)
    lot.sparkSession.sql(f"MERGE INTO {table} t USING source s ON {condition} "
                         "WHEN NOT MATCHED THEN INSERT *")


def traiter(lot: DataFrame, lot_id: int):
    """Un micro-batch. Une ligne sans tx_id ne peut pas être dédoublonnée : écartée et signalée."""
    lot = lot.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        lues = lot.count()
        valides = lot.where("tx_id IS NOT NULL")
        fusionner(valides, TABLE, ["tx_id"])
        ecartees = lues - valides.count()
        print(f"lot={lot_id} lues={lues} sans_tx_id={ecartees}",
              file=sys.stderr if ecartees else sys.stdout, flush=True)
    finally:
        lot.unpersist()


def main():
    spark = SparkSession.builder.appName("paytanja-bronze-transactions").getOrCreate()
    messages = (spark.readStream.format("kafka")
                .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP"])
                .option("subscribe", os.environ.get("TOPIC", "transactions"))
                # earliest : au premier démarrage, prendre tout l'historique du topic.
                # Ensuite, c'est le checkpoint qui décide.
                .option("startingOffsets", "earliest")
                .option("maxOffsetsPerTrigger", 50000)   # rattrapage par étapes (mémoire limitée)
                .load())
    (decoder(messages).writeStream
     .foreachBatch(traiter)
     .option("checkpointLocation",
             os.environ.get("CHECKPOINT_DIR", "/opt/paytanja-data/checkpoints/bronze_transactions"))
     # 10 s : Bronze n'est pas temps réel ; des lots plus gros font moins de petits fichiers.
     .trigger(processingTime="10 seconds")
     .start()
     .awaitTermination())


if __name__ == "__main__":
    main()
