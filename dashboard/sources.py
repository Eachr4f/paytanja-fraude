"""Sources du tableau de bord (T36) : Kafka, Cassandra, Iceberg. Toutes en lecture seule.

Variables d'environnement (valeurs par défaut entre parenthèses) :
  KAFKA_BOOTSTRAP (broker1:9092,broker2:9092,broker3:9092)
  TOPIC_ALERTES (alertes) : `alertes_demo` pour les fausses alertes de fausses_alertes.py
  TOPIC_TRANSACTIONS (transactions)
  CASSANDRA_HOST (cassandra-1), CASSANDRA_PORT (9042)
  WAREHOUSE (/opt/paytanja-data/warehouse) : entrepôt Iceberg, monté en lecture seule
"""
import json
import os
import threading
from pathlib import Path

from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaError, TopicPartition

from magasin import Magasin

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "broker1:9092,broker2:9092,broker3:9092")
TOPIC_ALERTES = os.environ.get("TOPIC_ALERTES", "alertes")
TOPIC_TRANSACTIONS = os.environ.get("TOPIC_TRANSACTIONS", "transactions")
CASSANDRA_HOST = os.environ.get("CASSANDRA_HOST", "cassandra-1")
CASSANDRA_PORT = int(os.environ.get("CASSANDRA_PORT", "9042"))
WAREHOUSE = Path(os.environ.get("WAREHOUSE", "/opt/paytanja-data/warehouse"))


# --- Kafka ------------------------------------------------------------------------------------
class Flux:
    """Deux fils de lecture qui remplissent un Magasin.

    - Le topic est relu depuis le début à chaque démarrage (assign + OFFSET_BEGINNING, aucun
      offset enregistré) : après un redémarrage, les compteurs retrouvent la même valeur.
    - Pas de groupe partagé : le tableau de bord ne prend aucun message à l'ingestion Bronze,
      chaque lecteur Kafka indépendant lit tout le topic.
    - Les transactions ne sont lues qu'une fois les alertes déjà publiées rattrapées : chaque
      transaction ancienne trouve donc son alerte au passage, et le tampon reste petit.
    """

    def __init__(self, magasin: Magasin):
        self.magasin = magasin
        self.alertes_rattrapees = threading.Event()
        self.erreur = None                       # dernière erreur Kafka, affichée par la page
        self.en_retard = {"alertes": None, "transactions": None}   # messages restant à rattraper

    def demarrer(self):
        threading.Thread(target=self._lire, args=(TOPIC_ALERTES, "alertes"), daemon=True).start()
        threading.Thread(target=self._lire, args=(TOPIC_TRANSACTIONS, "transactions"), daemon=True).start()

    def _consommateur(self, topic: str):
        c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"dashboard-{topic}",
                      "enable.auto.commit": False, "enable.partition.eof": True,
                      "auto.offset.reset": "earliest"})
        partitions = c.list_topics(topic, timeout=30).topics[topic].partitions
        if not partitions:
            raise RuntimeError(f"topic {topic} introuvable")
        tps = [TopicPartition(topic, p, OFFSET_BEGINNING) for p in partitions]
        fins = {tp.partition: c.get_watermark_offsets(tp, timeout=30)[1] for tp in tps}
        c.assign(tps)
        return c, fins

    def _lire(self, topic: str, genre: str):
        if genre == "transactions":
            self.alertes_rattrapees.wait()
        while True:
            try:
                self._boucle(topic, genre)
            except Exception as e:                 # Kafka injoignable au démarrage : on réessaie
                self.erreur = f"{topic} : {e}"
                threading.Event().wait(5)

    def _boucle(self, topic: str, genre: str):
        c, fins = self._consommateur(topic)
        lus = {p: 0 for p in fins}
        a_lire = sum(fins.values())
        ajouter = self.magasin.ajouter_alerte if genre == "alertes" else self.magasin.ajouter_transaction
        self.en_retard[genre] = a_lire
        rattrape = a_lire == 0
        if rattrape and genre == "alertes":
            self.alertes_rattrapees.set()
        while True:
            for msg in c.consume(num_messages=1000, timeout=0.5):
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        self.erreur = f"{topic} : {msg.error()}"
                    continue
                self.erreur = None
                lus[msg.partition()] = msg.offset() + 1
                try:
                    ajouter(json.loads(msg.value()))
                except (ValueError, TypeError, AttributeError):
                    self.magasin.illisibles += 1
            if not rattrape:
                reste = sum(max(fins[p] - lus[p], 0) for p in fins)
                self.en_retard[genre] = reste
                if reste == 0:
                    rattrape = True
                    if genre == "alertes":
                        self.alertes_rattrapees.set()


# --- Cassandra --------------------------------------------------------------------------------
class Cassandra:
    """Les 20 dernières transactions d'une carte (streaming/cassandra/schema.cql, requête de A6)."""

    REQUETE = ("SELECT ts, tx_id, montant, ville, commercant_id FROM paytanja.transactions_par_carte "
               "WHERE carte_id = ? LIMIT 20")

    def __init__(self):
        from cassandra import ConsistencyLevel
        from cassandra.cluster import Cluster
        self._session = Cluster([CASSANDRA_HOST], port=CASSANDRA_PORT, connect_timeout=5).connect()
        self._requete = self._session.prepare(self.REQUETE)
        self._requete.consistency_level = ConsistencyLevel.ONE   # un seul nœud dans le TP

    def transactions_carte(self, carte_id: str) -> list:
        return [r._asdict() for r in self._session.execute(self._requete, [carte_id], timeout=5)]


# --- Iceberg ----------------------------------------------------------------------------------
def lire_iceberg(nom: str):
    """Lit une table Iceberg sans Spark (pandas). Le catalogue « hadoop » du projet n'est pas géré
    par pyiceberg : on ouvre directement la dernière version, désignée par version-hint.text."""
    from pyiceberg.table import StaticTable
    espace, table = nom.split(".")
    metadonnees = WAREHOUSE / espace / table / "metadata"
    version = (metadonnees / "version-hint.text").read_text().strip()
    return StaticTable.from_metadata(f"file://{metadonnees}/v{version}.metadata.json").scan().to_pandas()
