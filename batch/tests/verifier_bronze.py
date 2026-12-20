"""Contrôle d'une table Bronze face à son topic Kafka : aucun doublon, aucun message perdu (T14, T15, T25).

  docker compose exec spark spark-submit /opt/paytanja/batch/tests/verifier_bronze.py [transactions|alertes]
Par défaut : transactions (clé tx_id). alertes : clé (tx_id, regle).
Peut tourner pendant l'ingestion : les messages sont relevés d'abord, puis Bronze a ATTENTE_S
(60) secondes pour les absorber. Sort en erreur s'il manque un message ou s'il y a un doublon.
Variable d'environnement : KAFKA_BOOTSTRAP (obligatoire).
"""
import os
import sys
import time
from pathlib import Path

from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "ingestion_bronze"))
import ingestion_alertes  # noqa: E402
import ingestion_transactions  # noqa: E402

# nom -> (topic, table, décodage, clé)
SOURCES = {
    "transactions": ("transactions", ingestion_transactions.TABLE, ingestion_transactions.decoder, ["tx_id"]),
    "alertes": ("alertes", ingestion_alertes.TABLE, ingestion_alertes.decoder, ingestion_alertes.CLE),
}

ATTENTE_S = int(os.environ.get("ATTENTE_S", "60"))


def main():
    nom = sys.argv[1] if len(sys.argv) > 1 else "transactions"
    topic, table, decoder, cle = SOURCES[nom]
    non_nulle = " AND ".join(f"{c} IS NOT NULL" for c in cle)
    spark = SparkSession.builder.appName(f"paytanja-verifier-bronze-{nom}").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    envoyes = decoder(spark.read.format("kafka")
                      .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP"])
                      .option("subscribe", topic)
                      .option("startingOffsets", "earliest")
                      .load()).select(*cle).where(non_nulle).distinct().localCheckpoint()
    limite = time.time() + ATTENTE_S
    while True:
        manquantes = envoyes.join(spark.table(table).select(*cle), cle, "left_anti").count()
        if manquantes == 0 or time.time() > limite:
            break
        time.sleep(5)
    cles = ", ".join(cle)
    lignes, distinctes = spark.sql(
        f"SELECT count(*), count(DISTINCT struct({cles})) FROM {table}").first()
    print(f"Kafka : {envoyes.count()} {nom} distinctes | Bronze : {lignes} lignes, {distinctes} ({cles}) distincts")
    print(f"Doublons : {lignes - distinctes} | Manquantes : {manquantes}")
    ok = manquantes == 0 and lignes == distinctes
    print("BRONZE OK" if ok else "ECHEC")
    spark.stop()
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
