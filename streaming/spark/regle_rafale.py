"""Règle « rafale » (T22, cahier A4) : plus de 5 transactions d'une carte en 1 minute.

  docker compose exec spark spark-submit /opt/paytanja/streaming/spark/regle_rafale.py
Variables d'environnement : celles de lecture.py, plus
  CHECKPOINT_DIR  (/opt/paytanja-data/checkpoints/rafale)
Ne lit jamais fraude_injectee. La publication dans Kafka relève de T23.
"""
import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lecture import lire_transactions

SEUIL = 5               # alerte au-delà de 5 transactions
FENETRE = "1 minute"
PAS = "10 seconds"      # fenêtres glissantes : une rafale à cheval sur deux minutes est vue


def rafales(transactions: DataFrame) -> DataFrame:
    """Une ligne par carte et par fenêtre dépassant le seuil ; tx_id = dernière transaction."""
    return (transactions
            .groupBy("carte_id", F.window("event_time", FENETRE, PAS))
            .agg(F.count("*").alias("nb_tx"),
                 F.max_by("tx_id", "event_time").alias("tx_id"))
            .where(F.col("nb_tx") > SEUIL))


def alertes_rafale(agreges: DataFrame) -> DataFrame:
    """Alertes au format contrats/alerte.md. Les fenêtres se chevauchent : une même
    transaction apparaît dans plusieurs lignes, d'où le dédoublonnage sur (tx_id, regle)."""
    return (agreges
            .select("tx_id",
                    F.lit("rafale").alias("regle"),
                    F.lit(1.0).alias("score"),
                    # session en UTC (spark-defaults.conf), d'où le suffixe Z
                    F.date_format(F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")
                    .alias("timestamp_alerte"))
            .dropDuplicates(["tx_id", "regle"]))


def traiter(lot: DataFrame, lot_id: int):
    """Un micro-batch : les fenêtres dont le compteur a changé et dépasse le seuil."""
    for a in alertes_rafale(lot).collect():   # quelques lignes au plus par micro-batch
        print(f"ALERTE lot={lot_id} tx_id={a.tx_id} regle={a.regle} "
              f"score={a.score} timestamp_alerte={a.timestamp_alerte}", flush=True)


def main():
    spark = SparkSession.builder.appName("paytanja-regle-rafale").getOrCreate()
    (rafales(lire_transactions(spark)).writeStream
     # update : émettre dès que le compteur dépasse 5. En append, Spark attendrait la fin
     # de la fenêtre plus le watermark, soit 1 à 2 minutes : hors objectif de 5 s.
     .outputMode("update")
     .foreachBatch(traiter)
     .option("checkpointLocation",
             os.environ.get("CHECKPOINT_DIR", "/opt/paytanja-data/checkpoints/rafale"))
     .trigger(processingTime="1 second")
     .start()
     .awaitTermination())


if __name__ == "__main__":
    main()
