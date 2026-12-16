"""Publication des alertes dans le topic `alertes` (T23, cahier A5).

Format : contrats/alerte.md. Clé du message = tx_id, valeur = JSON des quatre champs
du contrat (jamais fraude_injectee). Variables d'environnement : KAFKA_BOOTSTRAP
(obligatoire), TOPIC_ALERTES (alertes).

Garantie : au moins une fois. Après un redémarrage, un micro-batch rejoué peut réémettre
des alertes ; les consommateurs dédupliquent sur (tx_id, regle).
"""
import os

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def vers_messages(alertes: DataFrame) -> DataFrame:
    """Alertes (tx_id, regle, score, timestamp_alerte) -> colonnes `key` et `value` pour Kafka."""
    return alertes.select(
        F.col("tx_id").alias("key"),
        F.to_json(F.struct("tx_id", "regle", "score", "timestamp_alerte")).alias("value"))


def publier_alertes(alertes: DataFrame):
    """À appeler dans foreachBatch : écrit les alertes du micro-batch dans Kafka."""
    (vers_messages(alertes).write.format("kafka")
     .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP"])
     .option("kafka.acks", "all")   # aucune perte tant que min.insync.replicas=2 est respecté
     .option("topic", os.environ.get("TOPIC_ALERTES", "alertes"))
     .save())
