"""Démonstration de l'échec volontaire du contrôle qualité (T27).

Écrit dans Bronze, pour un jour sans vraies données (par défaut le 1er décembre 2026), 200 paiements
valides et 20 paiements au montant négatif. Le nettoyage (T26) met ces 20 lignes dans silver.rejets :
le taux de rejet (9 %) dépasse le seuil de 5 % et le DAG s'arrête à controle_qualite.

  docker compose exec spark spark-submit /opt/paytanja/batch/tests/demo_echec_qualite.py
  # Airflow : Trigger du DAG paytanja_quotidien avec jour = 2026-12-01 -> controle_qualite en échec
  docker compose exec spark spark-submit /opt/paytanja/batch/tests/demo_echec_qualite.py --nettoyer

--nettoyer retire de Bronze exactement les 220 tx_id créés (T-dead00000000 à T-dead000000db), arrivés
le jour de démonstration, puis vide ce jour dans Silver. Le script refuse un jour qui a de vraies données.
"""
import argparse
from datetime import date, datetime, timedelta

from pyspark.sql import SparkSession

BRONZE, SILVER, REJETS = "lakehouse.bronze.transactions", "lakehouse.silver.transactions", "lakehouse.silver.rejets"
VALIDES, NEGATIFS = 200, 20


def main():
    parametres = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parametres.add_argument("--jour", type=date.fromisoformat, default=date(2026, 12, 1))
    parametres.add_argument("--nettoyer", action="store_true", help="retirer les lignes de démonstration")
    args = parametres.parse_args()
    spark = SparkSession.builder.appName("paytanja-demo-qualite").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    debut = datetime.combine(args.jour, datetime.min.time())
    ids = [f"T-dead{i:08x}" for i in range(VALIDES + NEGATIFS)]
    # Filtre exact : un vrai tx_id peut aussi commencer par « dead » (hexadécimal).
    demo = f"tx_id IN ({', '.join(repr(i) for i in ids)}) AND to_date(ingested_at) = DATE '{args.jour}'"
    reelles = spark.sql(f"SELECT count(*) FROM {BRONZE} WHERE to_date(ingested_at) = DATE '{args.jour}' "
                        f"AND NOT ({demo})").first()[0]
    if reelles:
        raise SystemExit(f"{args.jour} contient {reelles} vraies transactions : choisir un jour sans données.")
    if args.nettoyer:
        spark.sql(f"DELETE FROM {BRONZE} WHERE {demo}")
        for table in (SILVER, REJETS):
            spark.sql(f"DELETE FROM {table} WHERE jour = DATE '{args.jour}'")
        print(f"Lignes de démonstration du {args.jour} retirées de Bronze et de Silver.")
    else:
        lignes = []
        for i in range(VALIDES + NEGATIFS):
            moment = debut + timedelta(hours=10, seconds=i)
            lignes.append((ids[i], f"{i % 50:016x}", -25.0 if i >= VALIDES else 300.0, "Tanger",
                           f"M-{i % 100 + 1:03d}", moment.isoformat(timespec="milliseconds") + "Z",
                           "aucune", moment + timedelta(seconds=1)))
        spark.createDataFrame(lignes, spark.table(BRONZE).schema).writeTo(BRONZE).append()
        print(f"{VALIDES} paiements valides et {NEGATIFS} au montant négatif écrits dans Bronze pour le {args.jour}.")
        print(f"Lancer le DAG avec jour = {args.jour} : controle_qualite doit échouer (taux de rejet 9 %).")
    spark.stop()


if __name__ == "__main__":
    main()
