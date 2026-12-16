"""Écriture des transactions dans Cassandra (T30, cahier A6) : table des 20 dernières
transactions d'une carte, paytanja.transactions_par_carte (streaming/cassandra/schema.cql).

  docker compose exec spark spark-submit /opt/paytanja/streaming/spark/ecriture_cassandra.py
Variables d'environnement : celles de lecture.py, plus
  CASSANDRA_HOST (cassandra-1), CASSANDRA_PORT (9042),
  CHECKPOINT_DIR (/opt/paytanja-data/checkpoints/cassandra)
Ne lit jamais fraude_injectee.

Pilote Python cassandra-driver dans foreachBatch (le connecteur Spark-Cassandra n'existe pas
pour Spark 4). Un INSERT Cassandra est un upsert : un micro-batch rejoué après redémarrage
réécrit les mêmes lignes sans créer de doublon. Un échec d'écriture arrête le job (rien n'est
perdu : le checkpoint rejoue le micro-batch au redémarrage).
"""
import os
import sys

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lecture import lire_transactions

KEYSPACE = "paytanja"
TABLE = "transactions_par_carte"
INSERT = (f"INSERT INTO {KEYSPACE}.{TABLE} (carte_id, ts, tx_id, montant, ville, commercant_id) "
          "VALUES (?, ?, ?, ?, ?, ?)")
CLE = (0, 1, 2)   # positions de carte_id, ts, tx_id : une clé nulle est refusée par Cassandra

_session = None


def selection(transactions: DataFrame) -> DataFrame:
    """Colonnes de la table. Le montant (double dans le contrat) devient un decimal à 2 décimales ;
    la date est envoyée en millisecondes depuis 1970 (le pilote les accepte), donc sans dépendre
    du fuseau horaire du processus Python."""
    return transactions.select(
        "carte_id",
        F.unix_millis("event_time").alias("ts"),
        "tx_id",
        F.col("montant").cast("decimal(12,2)").alias("montant"),
        "ville",
        "commercant_id")


def preparer(lignes) -> tuple:
    """Sépare les lignes écrivables (clé complète) des lignes rejetées. Retourne (valides, nb_rejetees)."""
    valides = [tuple(ligne) for ligne in lignes if all(ligne[i] is not None for i in CLE)]
    return valides, len(lignes) - len(valides)


def session():
    """Session Cassandra, créée au premier micro-batch puis réutilisée."""
    global _session
    if _session is None:
        from cassandra.cluster import Cluster
        _session = Cluster([os.environ.get("CASSANDRA_HOST", "cassandra-1")],
                           port=int(os.environ.get("CASSANDRA_PORT", "9042"))).connect()
    return _session


def ecrire(lignes, ma_session=None):
    """Écrit les lignes (tuples dans l'ordre de INSERT) au niveau de cohérence ONE : un seul nœud
    en TP. Lève une exception si une écriture échoue."""
    from cassandra import ConsistencyLevel
    from cassandra.concurrent import execute_concurrent_with_args
    ma_session = ma_session or session()
    requete = ma_session.prepare(INSERT)
    requete.consistency_level = ConsistencyLevel.ONE
    if lignes:
        execute_concurrent_with_args(ma_session, requete, lignes, concurrency=32)


def traiter(lot: DataFrame, lot_id: int):
    """Un micro-batch : quelques dizaines de lignes, ramenées sur le driver puis écrites."""
    valides, rejetees = preparer(selection(lot).collect())
    if rejetees:
        print(f"lot={lot_id} : {rejetees} ligne(s) rejetée(s) (carte_id, ts ou tx_id nul)",
              file=sys.stderr, flush=True)
    ecrire(valides)


def main():
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.appName("paytanja-ecriture-cassandra").getOrCreate()
    (lire_transactions(spark).writeStream
     .foreachBatch(traiter)
     .option("checkpointLocation",
             os.environ.get("CHECKPOINT_DIR", "/opt/paytanja-data/checkpoints/cassandra"))
     .trigger(processingTime="1 second")
     .start()
     .awaitTermination())


if __name__ == "__main__":
    main()
