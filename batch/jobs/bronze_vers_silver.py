"""Bronze -> Silver pour un jour (T26, cahier B3 et B3 bis). Lancé chaque nuit par le DAG Airflow.

  spark-submit /opt/paytanja/batch/jobs/bronze_vers_silver.py --jour 2026-12-19

Pour le jour J, prend les transactions de Bronze dont le jour est J, puis :
- type `timestamp` (texte -> date) ;
- garde une seule ligne par tx_id (la première arrivée) ;
- range les lignes valides dans silver.transactions et les autres dans silver.rejets, avec la raison.

Idempotent : les deux tables sont remplacées pour le jour J seulement (overwrite de la partition),
jamais complétées. Relancer pour le même jour donne le même résultat ; les autres jours ne changent pas.
"""
import argparse
from datetime import date

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

BRONZE = "lakehouse.bronze.transactions"
SILVER = "lakehouse.silver.transactions"
REJETS = "lakehouse.silver.rejets"

# contrats/transaction.md
VILLES = ["Tanger", "Casablanca", "Rabat", "Marrakech", "Agadir", "Fes"]
FRAUDES = ["aucune", "montant_anormal", "rafale", "commercant_risque", "voyage_impossible"]
AVANCE_MAX = "5 minutes"   # un paiement ne peut pas être daté après son arrivée (horloges décalées : 5 min)
COLONNES = ["tx_id", "carte_id", "montant", "ville", "commercant_id", "timestamp", "fraude_injectee",
            "ingested_at"]


def preparer(bronze: DataFrame) -> DataFrame:
    """Ajoute `ts` (date lue), `jour` et `raison` (null si la ligne est valide) à chaque ligne de Bronze."""
    ts = F.try_to_timestamp("timestamp")
    futur = ts > F.col("ingested_at") + F.expr(f"INTERVAL {AVANCE_MAX}")
    date_ok = ts.isNotNull() & ~futur
    commercant = F.regexp_extract("commercant_id", r"^M-(\d{3})$", 1)
    # Chaque contrôle donne un motif ou null ; concat_ws les assemble (vide si tout est bon).
    motifs = [
        F.when(~F.coalesce(F.col("tx_id").rlike(r"^T-[0-9a-f]{12}$"), F.lit(False)), "tx_id invalide"),
        F.when(~F.coalesce(F.col("carte_id").rlike(r"^[0-9a-f]{16}$"), F.lit(False)), "carte_id invalide"),
        F.when(F.col("montant").isNull() | (F.col("montant") <= 0), "montant invalide"),
        F.when(~F.coalesce(F.col("ville").isin(VILLES), F.lit(False)), "ville inconnue"),
        F.when(~F.coalesce(commercant.cast("int").between(1, 100), F.lit(False)), "commercant_id invalide"),
        F.when(ts.isNull(), "date illisible").when(futur, "date dans le futur"),
        F.when(~F.coalesce(F.col("fraude_injectee").isin(FRAUDES), F.lit(False)), "fraude_injectee invalide"),
    ]
    raison = F.concat_ws(", ", *motifs)
    return (bronze
            .withColumn("ts", ts)
            # Jour du paiement ; s'il n'a pas de date fiable, jour de son arrivée dans Bronze.
            .withColumn("jour", F.when(date_ok, F.to_date(ts)).otherwise(F.to_date("ingested_at")))
            .withColumn("raison", F.when(raison != "", raison)))


def separer(bronze: DataFrame, jour: date):
    """Retourne (valides, rejets) du jour, au format des tables Silver."""
    # ingested_at >= J : un paiement du jour J n'arrive jamais avant J. Ce filtre évite de lire
    # les partitions de Bronze plus anciennes. Pas de borne haute : un retardataire est pris.
    lignes = (preparer(bronze.where(F.col("ingested_at") >= F.lit(jour).cast("timestamp")))
              .where(F.col("jour") == F.lit(jour)))
    # Doublon de tx_id (filet de sécurité, l'ingestion n'en crée pas) : la première arrivée est gardée.
    rang = F.row_number().over(Window.partitionBy("tx_id").orderBy("ingested_at", "timestamp"))
    lignes = lignes.withColumn("raison", F.when(
        F.col("tx_id").isNotNull() & (rang > 1),
        F.concat_ws(", ", F.lit("doublon"), F.col("raison"))).otherwise(F.col("raison")))
    valides = (lignes.where(F.col("raison").isNull())
               .select(*COLONNES[:5], F.col("ts").alias("timestamp"), "fraude_injectee", "ingested_at", "jour"))
    rejets = lignes.where(F.col("raison").isNotNull()).select(*COLONNES, "raison", "jour")
    return valides, rejets


def remplacer_jour(df: DataFrame, table: str, jour: date):
    """Remplace la partition du jour par df, en une opération (vide la partition si df est vide)."""
    df.writeTo(table).overwrite(F.col("jour") == F.lit(jour))


def executer(spark: SparkSession, jour: date) -> dict:
    valides, rejets = separer(spark.table(BRONZE), jour)
    valides, rejets = valides.localCheckpoint(), rejets.localCheckpoint()   # calculés une seule fois
    remplacer_jour(valides, SILVER, jour)
    remplacer_jour(rejets, REJETS, jour)
    bilan = {"jour": str(jour), "valides": valides.count(), "rejets": rejets.count()}
    for ligne in rejets.groupBy("raison").count().orderBy(F.desc("count")).collect():
        bilan[f"rejet : {ligne.raison}"] = ligne["count"]
    return bilan


def main():
    parametres = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parametres.add_argument("--jour", required=True, type=date.fromisoformat, help="AAAA-MM-JJ (UTC)")
    jour = parametres.parse_args().jour
    spark = SparkSession.builder.appName(f"paytanja-bronze-vers-silver-{jour}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    for cle, valeur in executer(spark, jour).items():
        print(f"{cle} = {valeur}", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
