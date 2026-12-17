"""Contrôle de bronze.transactions face à Kafka : aucun doublon, aucune transaction perdue (T14, T15).

  docker compose exec spark spark-submit /opt/paytanja/batch/tests/verifier_bronze.py
Peut tourner pendant l'ingestion : les messages sont relevés d'abord, puis Bronze a ATTENTE_S
(60) secondes pour les absorber. Sort en erreur s'il manque une transaction ou s'il y a un doublon.
Variables d'environnement : KAFKA_BOOTSTRAP (obligatoire), TOPIC (transactions).
"""
import os
import sys
import time
from pathlib import Path

from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "ingestion_bronze"))
from ingestion_transactions import TABLE, decoder  # noqa: E402

ATTENTE_S = int(os.environ.get("ATTENTE_S", "60"))


def main():
    spark = SparkSession.builder.appName("paytanja-verifier-bronze").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    envoyes = decoder(spark.read.format("kafka")
                      .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP"])
                      .option("subscribe", os.environ.get("TOPIC", "transactions"))
                      .option("startingOffsets", "earliest")
                      .load()).select("tx_id").where("tx_id IS NOT NULL").distinct().localCheckpoint()
    limite = time.time() + ATTENTE_S
    while True:
        bronze = spark.table(TABLE).select("tx_id")
        manquantes = envoyes.join(bronze, "tx_id", "left_anti").count()
        if manquantes == 0 or time.time() > limite:
            break
        time.sleep(5)
    lignes, distinctes = spark.sql(f"SELECT count(*), count(DISTINCT tx_id) FROM {TABLE}").first()
    print(f"Kafka : {envoyes.count()} transactions | Bronze : {lignes} lignes, {distinctes} tx_id distincts")
    print(f"Doublons : {lignes - distinctes} | Manquantes : {manquantes}")
    ok = manquantes == 0 and lignes == distinctes
    print("BRONZE OK" if ok else "ECHEC")
    spark.stop()
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
