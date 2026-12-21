"""Règle « montant anormal » (T21, cahier A3) : montant > 10 x la moyenne de la carte.
Ce job publie aussi la règle « commerçant à risque » (T24, regle_commercant.py), dans le même
foreachBatch et le même checkpoint.

  docker compose exec spark spark-submit /opt/paytanja/streaming/spark/regle_montant.py
Variables d'environnement : celles de lecture.py, plus
  GOLD_CSV        faux Gold, pour tester sans Airflow ; si absente (cas normal), la table
                  lakehouse.gold.moyenne_carte est lue. Le Gold utilisé est affiché au démarrage.
  CHECKPOINT_DIR  (/opt/paytanja-data/checkpoints/montant)
Voir aussi publication.py (TOPIC_ALERTES).
Ne lit jamais fraude_injectee. Les alertes sont publiées dans le topic `alertes`.
"""
import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lecture import lire_transactions
from publication import publier_alertes
from regle_commercant import alertes_commercant, lire_surveilles

TABLE_GOLD = "lakehouse.gold.moyenne_carte"   # contrats/gold_moyenne_carte.md
SCHEMA_GOLD = "carte_id string, moyenne_montant double, nb_transactions bigint, date_calcul date"
SEUIL = 10


def lire_gold(spark: SparkSession):
    """Relit le Gold. Retourne None si la table n'existe pas encore."""
    chemin = os.environ.get("GOLD_CSV")
    if chemin:
        return spark.read.csv(chemin, header=True, schema=SCHEMA_GOLD, enforceSchema=False)
    return spark.table(TABLE_GOLD) if spark.catalog.tableExists(TABLE_GOLD) else None


def decrire_gold(gold) -> str:
    """Une ligne qui dit quel Gold la règle utilise : à vérifier au démarrage."""
    chemin = os.environ.get("GOLD_CSV")
    if gold is None:
        return f"ATTENTION : table {TABLE_GOLD} absente, aucune alerte montant anormal"
    resume = gold.agg(F.count("*").alias("cartes"), F.max("date_calcul").alias("date")).first()
    if chemin:
        return f"ATTENTION : faux Gold utilisé (GOLD_CSV={chemin}), {resume.cartes} cartes"
    return f"Gold utilisé : table {TABLE_GOLD}, {resume.cartes} cartes, calculée le {resume.date}"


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
    """Un micro-batch : le Gold et la liste des commerçants surveillés sont relus ici
    (mise à jour quotidienne du Gold, modification de la liste sans redémarrage)."""
    spark = lot.sparkSession
    publier_alertes(alertes_montant(lot, lire_gold(spark))
                    .unionByName(alertes_commercant(lot, lire_surveilles(spark))))


def main():
    spark = SparkSession.builder.appName("paytanja-regle-montant").getOrCreate()
    # Le Gold est relu à chaque micro-batch ; ce message montre la source dès le lancement.
    print(decrire_gold(lire_gold(spark)), flush=True)
    (lire_transactions(spark).writeStream
     .foreachBatch(traiter)
     .option("checkpointLocation",
             os.environ.get("CHECKPOINT_DIR", "/opt/paytanja-data/checkpoints/montant"))
     .trigger(processingTime="1 second")
     .start()
     .awaitTermination())


if __name__ == "__main__":
    main()
