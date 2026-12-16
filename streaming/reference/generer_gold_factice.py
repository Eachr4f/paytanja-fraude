"""Faux Gold « moyenne par carte » (T21), en attendant celui du batch.

Mêmes colonnes que contrats/gold_moyenne_carte.md. Les pseudonymes dépendent de
PAYTANJA_SECRET : le fichier est propre à chaque machine et n'est pas versionné.
Depuis infra/ (le secret est lu dans infra/.env) :
  docker compose --profile producteur run --rm -v "${PWD}/../streaming:/work" producteur python /work/reference/generer_gold_factice.py
"""
import csv
import sys
from datetime import datetime, timezone
from pathlib import Path

REFERENCE = Path(__file__).resolve().parent
sys.path.insert(0, str(REFERENCE.parent / "producteur"))
from generateur import Generateur, charger_villes  # noqa: E402
from pseudonymisation import charger_secret  # noqa: E402

SORTIE = REFERENCE / "gold_moyenne_carte_factice.csv"


def main():
    # Mêmes profils de cartes que le producteur (graine fixe).
    cartes = Generateur(charger_villes(str(REFERENCE / "villes.csv")), charger_secret()).cartes
    jour = datetime.now(timezone.utc).date().isoformat()
    with open(SORTIE, "w", newline="", encoding="utf-8") as f:
        ecrivain = csv.writer(f)
        ecrivain.writerow(["carte_id", "moyenne_montant", "nb_transactions", "date_calcul"])
        ecrivain.writerows([c.pseudo, c.moyenne, 1, jour] for c in cartes)
    print(f"{len(cartes)} cartes écrites dans {SORTIE}")


if __name__ == "__main__":
    main()
