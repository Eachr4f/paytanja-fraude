"""Silver -> Gold pour un jour (T28, cahier B5). Dernière tâche du DAG, après le contrôle qualité.

  spark-submit /opt/paytanja/batch/jobs/silver_vers_gold.py --jour 2026-12-19

Produit deux tables :
- gold.kpi_jour_ville : par ville, nombre et montant des transactions du jour J, et nombre d'alertes
  par règle. Seule la partition du jour J est remplacée.
- gold.moyenne_carte (contrats/gold_moyenne_carte.md) : montant habituel de chaque carte, la MÉDIANE de
  ses montants sur les 30 jours qui finissent à J, sans les transactions signalées « montant anormal »
  (colonne moyenne_montant, nom gardé pour le contrat). Table remplacée en entier,
  en une opération : la règle temps réel voit l'ancienne version ou la nouvelle, jamais un mélange.

fraude_injectee n'est jamais lu : c'est la réponse attendue, réservée à l'évaluation.
"""
import argparse
from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

SILVER = "lakehouse.silver.transactions"
ALERTES = "lakehouse.bronze.alertes"
KPI = "lakehouse.gold.kpi_jour_ville"
MOYENNE = "lakehouse.gold.moyenne_carte"
REGLES = ["montant_anormal", "rafale", "commercant_risque", "voyage_impossible"]   # contrats/alerte.md
FENETRE_JOURS = 30


def alertes_depuis(spark: SparkSession, debut: date) -> DataFrame:
    """Alertes (tx_id, regle) arrivées depuis `debut`, une seule par couple."""
    # Une alerte arrive après sa transaction : filtrer sur ingested_at évite de lire les vieilles partitions.
    return (spark.table(ALERTES).where(F.col("ingested_at") >= F.lit(debut).cast("timestamp"))
            .select("tx_id", "regle").dropDuplicates())


def kpi_jour_ville(spark: SparkSession, jour: date) -> DataFrame:
    tx = spark.table(SILVER).where(F.col("jour") == F.lit(jour)).select("tx_id", "ville", "montant")
    par_ville = tx.groupBy("ville").agg(F.count("*").alias("nb_transactions"),
                                        F.sum("montant").cast("decimal(18,2)").alias("montant_total"))
    # Chaque alerte est rattachée à la ville et au jour de sa transaction (jointure sur tx_id).
    alertes = (alertes_depuis(spark, jour).join(tx.select("tx_id", "ville"), "tx_id")
               .groupBy("ville").pivot("regle", REGLES).count())
    return (par_ville.join(alertes, "ville", "left")
            .select(F.lit(jour).alias("jour"), "ville", "nb_transactions", "montant_total",
                    *[F.coalesce(F.col(r), F.lit(0)).cast("bigint").alias(f"nb_alertes_{r}") for r in REGLES]))


def moyenne_carte(spark: SparkSession, jour: date) -> DataFrame:
    debut = jour - timedelta(days=FENETRE_JOURS - 1)
    tx = spark.table(SILVER).where(F.col("jour").between(F.lit(debut), F.lit(jour)))
    # Une fraude ne doit pas gonfler la référence de sa carte : sinon la fraude suivante passerait.
    # 1. Les fraudes signalées sont exclues. 2. Les fraudes NON signalées (règles arrêtées, alerte
    # perdue) restent : la médiane les ignore presque, alors qu'une seule fraude à x15 sur 30
    # paiements gonfle la moyenne d'environ 50 %. fraude_injectee n'est jamais lu.
    fraudes = alertes_depuis(spark, debut).where(F.col("regle") == "montant_anormal").select("tx_id")
    return (tx.join(fraudes, "tx_id", "left_anti")
            .groupBy("carte_id")
            .agg(F.median("montant").alias("moyenne_montant"), F.count("*").alias("nb_transactions"))
            .withColumn("date_calcul", F.lit(jour)))


def executer(spark: SparkSession, jour: date) -> dict:
    kpi = kpi_jour_ville(spark, jour).localCheckpoint()
    kpi.writeTo(KPI).overwrite(F.col("jour") == F.lit(jour))
    bilan = {"jour": str(jour), "kpi : villes": kpi.count(),
             "kpi : transactions": kpi.agg(F.sum("nb_transactions")).first()[0] or 0}

    # Relancer un jour ancien ne doit pas remplacer une moyenne plus récente par une plus vieille.
    derniere = spark.table(MOYENNE).agg(F.max("date_calcul")).first()[0]
    if derniere and derniere > jour:
        bilan["moyenne_carte"] = f"inchangée (déjà calculée au {derniere}, plus récent que {jour})"
        return bilan
    moyennes = moyenne_carte(spark, jour).localCheckpoint()
    moyennes.writeTo(MOYENNE).overwrite(F.lit(True))   # toute la table, en un seul snapshot
    bilan["moyenne_carte : cartes"] = moyennes.count()
    bilan["moyenne_carte : date_calcul"] = str(jour)
    return bilan


def main():
    parametres = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parametres.add_argument("--jour", required=True, type=date.fromisoformat, help="AAAA-MM-JJ (UTC)")
    jour = parametres.parse_args().jour
    spark = SparkSession.builder.appName(f"paytanja-silver-vers-gold-{jour}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    for cle, valeur in executer(spark, jour).items():
        print(f"{cle} = {valeur}", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
