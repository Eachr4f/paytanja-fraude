"""Règle « commerçant à risque » (T24, cahier A9.2) : transaction chez un commerçant surveillé.

Pas de job propre : le job de regle_montant.py l'appelle dans le même foreachBatch.
Variable d'environnement : COMMERCANTS_SURVEILLES (streaming/reference/commercants_surveilles.csv)
La liste est relue à chaque micro-batch : une modification du fichier est prise en compte au
micro-batch suivant. Ne lit jamais fraude_injectee.
"""
import os
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

SCORE = 1.0   # contrat : 1.0 quand une règle simple se déclenche
CHEMIN_DEFAUT = Path(__file__).resolve().parent.parent / "reference" / "commercants_surveilles.csv"


def lire_surveilles(spark: SparkSession) -> DataFrame:
    """Relit la liste (colonne commercant_id), sans doublon : un doublon créerait deux alertes."""
    chemin = os.environ.get("COMMERCANTS_SURVEILLES", str(CHEMIN_DEFAUT))
    liste = spark.read.csv(chemin, header=True, schema="commercant_id string", enforceSchema=False)
    return liste.select(F.trim("commercant_id").alias("commercant_id")).distinct()


def alertes_commercant(transactions: DataFrame, surveilles: DataFrame) -> DataFrame:
    """Alertes au format contrats/alerte.md : une par transaction chez un commerçant surveillé."""
    return (transactions
            .join(F.broadcast(surveilles), "commercant_id", "inner")
            .select("tx_id",
                    F.lit("commercant_risque").alias("regle"),
                    F.lit(SCORE).alias("score"),
                    # session en UTC (spark-defaults.conf), d'où le suffixe Z
                    F.date_format(F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")
                    .alias("timestamp_alerte")))
