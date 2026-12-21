"""Contrôle qualité bloquant de Silver pour un jour (T27, cahier B4). Tâche du DAG entre Silver et Gold.

  spark-submit /opt/paytanja/batch/jobs/controle_qualite.py --jour 2026-12-19

Affiche chaque contrôle avec sa valeur et son seuil. Si un seul échoue, le script sort en erreur :
la tâche Airflow échoue et Gold n'est pas recalculé (mieux vaut aucun Gold qu'un Gold faux).
Les contrôles relisent Silver sans réutiliser le code de bronze_vers_silver.py : une erreur
dans le nettoyage est donc détectée.
"""
import argparse
import sys
from datetime import date

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SILVER = "lakehouse.silver.transactions"
REJETS = "lakehouse.silver.rejets"
VILLES = ["Tanger", "Casablanca", "Rabat", "Marrakech", "Agadir", "Fes"]          # contrats/transaction.md
FRAUDES = ["aucune", "montant_anormal", "rafale", "commercant_risque", "voyage_impossible"]
OBLIGATOIRES = ["tx_id", "carte_id", "montant", "ville", "commercant_id", "timestamp", "fraude_injectee"]
TAUX_REJET_MAX = 0.05   # au-delà de 5 % de lignes rejetées, la source est probablement en panne


def mesurer(spark: SparkSession, jour: date) -> dict:
    """Calcule les mesures du jour en une lecture de Silver et une des rejets."""
    s = spark.table(SILVER).where(F.col("jour") == F.lit(jour))
    m = s.agg(
        F.count("*").alias("lignes"),
        F.countDistinct("tx_id").alias("tx_id_distincts"),
        F.sum(F.when(F.greatest(*[F.col(c).isNull() for c in OBLIGATOIRES]), 1).otherwise(0)).alias("nuls"),
        F.sum(F.when(F.col("montant") <= 0, 1).otherwise(0)).alias("montants_invalides"),
        F.sum(F.when(~F.col("ville").isin(VILLES), 1).otherwise(0)).alias("villes_inconnues"),
        F.sum(F.when(F.to_date("timestamp") != F.col("jour"), 1).otherwise(0)).alias("hors_du_jour"),
        F.sum(F.when(~F.col("fraude_injectee").isin(FRAUDES), 1).otherwise(0)).alias("fraudes_invalides"),
    ).first().asDict()
    m = {k: v or 0 for k, v in m.items()}
    m["rejets"] = spark.table(REJETS).where(F.col("jour") == F.lit(jour)).count()
    total = m["lignes"] + m["rejets"]
    m["taux_rejet"] = m["rejets"] / total if total else 0.0
    return m


def controler(m: dict) -> list:
    """Liste de (contrôle, valeur, seuil, réussi)."""
    return [
        ("Silver du jour non vide", m["lignes"], "> 0", m["lignes"] > 0),
        ("tx_id en double", m["lignes"] - m["tx_id_distincts"], "0", m["lignes"] == m["tx_id_distincts"]),
        ("Lignes avec un champ obligatoire nul", m["nuls"], "0", m["nuls"] == 0),
        ("Montants <= 0", m["montants_invalides"], "0", m["montants_invalides"] == 0),
        ("Villes inconnues", m["villes_inconnues"], "0", m["villes_inconnues"] == 0),
        ("Dates hors du jour traité", m["hors_du_jour"], "0", m["hors_du_jour"] == 0),
        ("fraude_injectee hors contrat", m["fraudes_invalides"], "0", m["fraudes_invalides"] == 0),
        ("Taux de rejet", f"{m['taux_rejet']:.2%}", f"<= {TAUX_REJET_MAX:.0%}", m["taux_rejet"] <= TAUX_REJET_MAX),
    ]


def main():
    parametres = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parametres.add_argument("--jour", required=True, type=date.fromisoformat, help="AAAA-MM-JJ (UTC)")
    jour = parametres.parse_args().jour
    spark = SparkSession.builder.appName(f"paytanja-controle-qualite-{jour}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    m = mesurer(spark, jour)
    spark.stop()
    resultats = controler(m)
    print(f"Contrôle qualité du {jour} : {m['lignes']} lignes dans Silver, {m['rejets']} rejets", flush=True)
    for nom, valeur, seuil, ok in resultats:
        print(f"  [{'OK' if ok else 'ECHEC'}] {nom} : {valeur} (seuil {seuil})", flush=True)
    echecs = [nom for nom, _, _, ok in resultats if not ok]
    if echecs:
        # Code 1 : la tâche Airflow échoue (le code 99 la marquerait seulement « sautée »).
        print("CONTROLE QUALITE ECHOUE : " + ", ".join(echecs), file=sys.stderr, flush=True)
        sys.exit(1)
    print("CONTROLE QUALITE REUSSI", flush=True)


if __name__ == "__main__":
    main()
