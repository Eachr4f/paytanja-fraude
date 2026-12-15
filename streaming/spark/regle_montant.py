"""Règle « montant anormal » (T21, cahier A3) : montant > 10 x la moyenne de la carte.

  docker compose exec spark spark-submit /opt/paytanja/streaming/spark/regle_montant.py
Variables d'environnement : celles de lecture.py, plus
  GOLD_CSV        faux Gold ; si absente, la table lakehouse.gold.moyenne_carte est lue
  CHECKPOINT_DIR  (/opt/paytanja-data/checkpoints/montant)
Ne lit jamais fraude_injectee. La publication dans Kafka relève de T23.
"""
import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lecture import lire_transactions

TABLE_GOLD = "lakehouse.gold.moyenne_carte"   # contrats/gold_moyenne_carte.md
SCHEMA_GOLD = "carte_id string, moyenne_montant double, nb_transactions bigint, date_calcul date"
SEUIL = 10


def lire_gold(spark: SparkSession):
    """Relit le Gold. Retourne None si la table n'existe pas encore."""
    chemin = os.environ.get("GOLD_CSV")
    if chemin:
        return spark.read.csv(chemin, header=True, schema=SCHEMA_GOLD, enforceSchema=False)
    return spark.table(TABLE_GOLD) if spark.catalog.tableExists(TABLE_GOLD) else None


def alertes_montant(transactions: DataFrame, gold) -> DataFrame:
    """Alertes au format contrats/alerte.md. Carte sans moyenne ou Gold absent : aucune."""
    if gold is None:
        jointes = transactions.withColumn("moyenne_montant", F.lit(None).cast("double"))
    else:
        moyennes = gold.select("carte_id", "moyenne_montant")
        jointes = transactions.join(F.broadcast(moyennes), "carte_id", "left")
    return (jointes
            # moyenne nulle -> comparaison nulle -> ligne écartée
            .where(F.col("montant") > SEUIL * F.col("moyenne_montant"))
            .select("tx_id",
                    F.lit("montant_anormal").alias("regle"),
                    F.lit(1.0).alias("score"),
                    # session en UTC (spark-defaults.conf), d'où le suffixe Z
                    F.date_format(F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")
                    .alias("timestamp_alerte")))


def traiter(lot: DataFrame, lot_id: int):
    """Un micro-batch : le Gold est relu ici pour voir la mise à jour quotidienne."""
    alertes = alertes_montant(lot, lire_gold(lot.sparkSession)).collect()
    for a in alertes:   # quelques lignes au plus par micro-batch
        print(f"ALERTE lot={lot_id} tx_id={a.tx_id} regle={a.regle} "
              f"score={a.score} timestamp_alerte={a.timestamp_alerte}", flush=True)


def main():
    spark = SparkSession.builder.appName("paytanja-regle-montant").getOrCreate()
    (lire_transactions(spark).writeStream
     .foreachBatch(traiter)
     .option("checkpointLocation",
             os.environ.get("CHECKPOINT_DIR", "/opt/paytanja-data/checkpoints/montant"))
     .trigger(processingTime="1 second")
     .start()
     .awaitTermination())


if __name__ == "__main__":
    main()
