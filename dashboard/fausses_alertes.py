"""Fausses alertes de secours pour le tableau de bord (T36, cahier B9.1), au format contrats/alerte.md.

  docker compose exec dashboard python fausses_alertes.py            # Ctrl+C pour arrêter
puis relancer le tableau de bord sur ce topic :
  TOPIC_ALERTES=alertes_demo docker compose --profile dashboard up -d dashboard

Sert à montrer l'écran sans Spark (démonstration de secours, panne des règles).
Écrit dans le topic `alertes_demo`, JAMAIS dans `alertes` : l'ingestion Bronze lit `alertes`, et de
fausses alertes y fausseraient Gold et l'évaluation. Le topic est créé s'il n'existe pas.
Variables : KAFKA_BOOTSTRAP, TOPIC_DEMO (alertes_demo), ALERTES_PAR_SECONDE (2).
"""
import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "broker1:9092,broker2:9092,broker3:9092")
TOPIC = os.environ.get("TOPIC_DEMO", "alertes_demo")
PAR_SECONDE = float(os.environ.get("ALERTES_PAR_SECONDE", "2"))
# Proportions proches de la mesure du 22 déc. (T34) : beaucoup de « commerçant », peu de « montant ».
POIDS = {"montant_anormal": 3, "rafale": 15, "commercant_risque": 75, "voyage_impossible": 7}


def creer_topic():
    if TOPIC == "alertes":
        raise SystemExit("Refusé : les fausses alertes ne vont jamais dans le topic `alertes`.")
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    if TOPIC not in admin.list_topics(timeout=15).topics:
        admin.create_topics([NewTopic(TOPIC, num_partitions=6, replication_factor=3)])[TOPIC].result()
        print(f"Topic {TOPIC} créé (6 partitions, réplication 3).", flush=True)


def alerte() -> dict:
    regle = random.choices(list(POIDS), weights=list(POIDS.values()))[0]
    maintenant = datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    return {"tx_id": "T-" + uuid.uuid4().hex[:12], "regle": regle, "score": 1.0, "timestamp_alerte": maintenant}


def main():
    creer_topic()
    producteur = Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all", "enable.idempotence": True})
    print(f"Fausses alertes -> {TOPIC}, {PAR_SECONDE}/s. Ctrl+C pour arrêter.", flush=True)
    envoyees = 0
    try:
        while True:
            a = alerte()
            producteur.produce(TOPIC, key=a["tx_id"], value=json.dumps(a))
            producteur.poll(0)
            envoyees += 1
            if envoyees % 20 == 0:
                print(f"envoyees={envoyees}", flush=True)
            time.sleep(random.expovariate(PAR_SECONDE))
    except KeyboardInterrupt:
        pass
    finally:
        producteur.flush(10)
        print(f"Arrêt : envoyees={envoyees}", flush=True)


if __name__ == "__main__":
    main()
