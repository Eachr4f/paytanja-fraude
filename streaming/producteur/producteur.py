"""Producteur fiable de transactions PayTanja (T11).

acks=all + idempotence, clé = carte_id (pseudonymisé, T12), topic `transactions`.
Configuration par variables d'environnement (valeurs par défaut entre parenthèses) :
  KAFKA_BOOTSTRAP (broker1:9092,broker2:9092,broker3:9092), TOPIC (transactions),
  TX_PAR_SECONDE (25), VILLES_CSV (/app/reference/villes.csv),
  FRAUDE_MONTANT_INTERVALLE_S (20), FRAUDE_RAFALE_INTERVALLE_S (30),
  FRAUDE_COMMERCANT_INTERVALLE_S (20), COMMERCANTS_CSV (/app/reference/commercants_surveilles.csv),
  PAYTANJA_SECRET (obligatoire).
"""
import json
import os
import signal
import sys
import time

from confluent_kafka import Producer

from generateur import Generateur, charger_commercants, charger_villes
from pseudonymisation import charger_secret

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "broker1:9092,broker2:9092,broker3:9092")
TOPIC = os.environ.get("TOPIC", "transactions")
TX_PAR_SECONDE = float(os.environ.get("TX_PAR_SECONDE", "25"))
VILLES_CSV = os.environ.get("VILLES_CSV", "/app/reference/villes.csv")
INTERVALLE_MONTANT_S = float(os.environ.get("FRAUDE_MONTANT_INTERVALLE_S", "20"))
INTERVALLE_RAFALE_S = float(os.environ.get("FRAUDE_RAFALE_INTERVALLE_S", "30"))
COMMERCANTS_CSV = os.environ.get("COMMERCANTS_CSV", "/app/reference/commercants_surveilles.csv")
INTERVALLE_COMMERCANT_S = float(os.environ.get("FRAUDE_COMMERCANT_INTERVALLE_S", "20"))
PERIODE_STATS_S = 10

stats = {"produites": 0, "livrees": 0, "echecs": 0}
en_marche = True


def arreter(*_):
    global en_marche
    en_marche = False


def livraison(erreur, _msg):
    if erreur is not None:
        stats["echecs"] += 1
        print(f"ECHEC de livraison : {erreur}", file=sys.stderr, flush=True)
    else:
        stats["livrees"] += 1


def envoyer(producteur, tx):
    valeur = json.dumps(tx).encode("utf-8")
    while en_marche:
        try:
            producteur.produce(TOPIC, key=tx["carte_id"], value=valeur, on_delivery=livraison)
            stats["produites"] += 1
            return
        except BufferError:           # file interne pleine (ex. broker injoignable) : on laisse partir
            producteur.poll(1)


def creer_producteur():
    return Producer({
        "bootstrap.servers": BOOTSTRAP,
        "client.id": "producteur-paytanja",
        "acks": "all",
        "enable.idempotence": True,
        "linger.ms": 5,
        # Doit dépasser la pause d'écriture d'environ 30 s observée quand un broker tombe (T04).
        "delivery.timeout.ms": 120000,
    })


def main():
    signal.signal(signal.SIGTERM, arreter)
    signal.signal(signal.SIGINT, arreter)

    generateur = Generateur(charger_villes(VILLES_CSV), charger_secret(), TX_PAR_SECONDE,
                            INTERVALLE_MONTANT_S, INTERVALLE_RAFALE_S,
                            commercants_surveilles=charger_commercants(COMMERCANTS_CSV),
                            intervalle_commercant_s=INTERVALLE_COMMERCANT_S)
    producteur = creer_producteur()
    print(f"Producteur démarré : topic={TOPIC} bootstrap={BOOTSTRAP} cible={TX_PAR_SECONDE} tx/s", flush=True)

    t0 = time.time()
    generateur.demarrer(t0)
    derniere_stat, produites_precedentes = t0, 0
    while en_marche:
        maintenant = time.time()
        for tx in generateur.evenements_dus(maintenant):
            envoyer(producteur, tx)
        if maintenant - derniere_stat >= PERIODE_STATS_S:
            debit = (stats["produites"] - produites_precedentes) / (maintenant - derniere_stat)
            print(f"produites={stats['produites']} livrees={stats['livrees']} echecs={stats['echecs']} "
                  f"en_attente={len(producteur)} debit={debit:.1f} tx/s", flush=True)
            derniere_stat, produites_precedentes = maintenant, stats["produites"]
        producteur.poll(max(0.0, min(0.05, generateur.prochaine_echeance() - time.time())))

    restants = producteur.flush(10)
    print(f"Arrêt : produites={stats['produites']} livrees={stats['livrees']} "
          f"echecs={stats['echecs']} non_livrees={restants}", flush=True)
    return 1 if (stats["echecs"] or restants) else 0


if __name__ == "__main__":
    sys.exit(main())
