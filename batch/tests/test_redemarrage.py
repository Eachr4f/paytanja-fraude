"""Test de redémarrage de l'ingestion Bronze (T15) : le job est tué (SIGKILL) en plein micro-batch,
à des moments choisis, puis relancé. À la fin, Bronze est comparé à Kafka.

  docker compose exec spark python3 /opt/paytanja/batch/tests/test_redemarrage.py
Prérequis : Kafka et le producteur démarrés. Durée : environ 7 minutes. Sort en erreur si échec.
Utilise un entrepôt et un checkpoint temporaires : les vraies tables ne sont pas touchées.

Moments d'arrêt, repérés grâce au checkpoint (offsets/N écrit au début du micro-batch N, commits/N à la fin) :
- lecture  : le micro-batch vient de commencer, rien n'est écrit. Risque : perdre ces lignes.
- pendant  : moment au hasard pendant le traitement.
- ecriture : Bronze est écrit, mais le checkpoint ne le sait pas encore. Risque : écrire deux fois.
"""
import json
import os
import random
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

BATCH = Path(__file__).resolve().parent.parent
MOMENTS = ["lecture", "pendant", "ecriture"] * 2
DELAI_MAX_S = 120

dossier = Path(tempfile.mkdtemp(prefix="redemarrage-"))
checkpoint = dossier / "checkpoint"
metadonnees = dossier / "warehouse/bronze/transactions/metadata"
journal = dossier / "job.log"
ENV = {**os.environ, "CHECKPOINT_DIR": str(checkpoint)}


def commande(script):
    return ["spark-submit", "--conf", f"spark.sql.catalog.lakehouse.warehouse=file://{dossier}/warehouse",
            str(BATCH / script)]


def plus_grand(chemin: Path, motif: str) -> int:
    """Plus grand numéro parmi les fichiers du dossier (-1 si aucun)."""
    if not chemin.is_dir():
        return -1
    return max((int(m.group(1)) for f in os.listdir(chemin) if (m := re.fullmatch(motif, f))), default=-1)


def debut():
    return plus_grand(checkpoint / "offsets", r"(\d+)")


def fin():
    return plus_grand(checkpoint / "commits", r"(\d+)")


def version():
    """Version de la table : augmente de 1 à chaque écriture dans Bronze."""
    return plus_grand(metadonnees, r"v(\d+)\.metadata\.json")


def lignes() -> int:
    """Nombre de lignes de la table, lu dans les métadonnées Iceberg de la dernière version."""
    contenu = json.loads((metadonnees / f"v{version()}.metadata.json").read_text())
    courant = contenu.get("current-snapshot-id")
    return next((int(s["summary"]["total-records"]) for s in contenu.get("snapshots", [])
                 if s["snapshot-id"] == courant), 0)


def attendre(condition, quoi, job):
    limite = time.time() + DELAI_MAX_S
    while not condition():
        if job.poll() is not None:
            raise SystemExit(f"ECHEC : le job s'est arrêté seul en attendant : {quoi}. Voir {journal}")
        if time.time() > limite:
            raise SystemExit(f"ECHEC : délai dépassé en attendant : {quoi} (producteur démarré ?). Voir {journal}")
        time.sleep(0.002)


def lancer():
    with open(journal, "a") as f:
        return subprocess.Popen(commande("ingestion_bronze/ingestion_transactions.py"), env=ENV,
                                stdout=f, stderr=f, start_new_session=True)


def tuer(job):
    os.killpg(job.pid, signal.SIGKILL)   # tout le groupe : Python et la JVM Spark
    job.wait()


def main():
    subprocess.run(commande("iceberg/creer_tables.py"), env=ENV, check=True,
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    job = lancer()
    try:
        attendre(lambda: fin() >= 0, "premier micro-batch", job)
        print("arrêt | moment   | lot | lignes écrites avant l'arrêt | checkpoint à jour | lignes ajoutées au rejeu", flush=True)
        for i, moment in enumerate(MOMENTS, 1):
            lot = fin() + 1
            avant, lignes_avant = version(), lignes()
            attendre(lambda: debut() >= lot, f"début du lot {lot}", job)
            if moment == "pendant":
                time.sleep(random.uniform(0.1, 0.8))
            elif moment == "ecriture":
                attendre(lambda: version() > avant, f"écriture du lot {lot}", job)
            tuer(job)
            valide, lignes_arret = fin() >= lot, lignes()
            job = lancer()
            attendre(lambda: fin() >= lot, f"rejeu du lot {lot}", job)
            rejeu = "lot non rejoué" if valide else lignes() - lignes_arret
            print(f"{i:5} | {moment:8} | {lot:3} | {lignes_arret - lignes_avant:27} | "
                  f"{'oui' if valide else 'non':17} | {rejeu}", flush=True)
        verdict = subprocess.run(commande("tests/verifier_bronze.py"), env=ENV, text=True,
                                 stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
        print(verdict.stdout, end="")
    finally:
        if job.poll() is None:
            tuer(job)
    if verdict.returncode == 0:
        shutil.rmtree(dossier)
        print(f"REDEMARRAGE OK : {len(MOMENTS)} arrêts brutaux")
    else:
        print(f"Données gardées pour analyse : {dossier}")
    sys.exit(verdict.returncode)


if __name__ == "__main__":
    main()
