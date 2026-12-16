"""Génération des transactions et des fraudes injectées (T11).

Logique pure, sans Kafka : le producteur (producteur.py) l'appelle à chaque tour de boucle.
Format des messages : contrats/transaction.md.

Principes :
- Chaque carte a une moyenne de base et une ville d'attache (profils fixes, graine fixe).
- Transactions honnêtes : au moins 15 s entre deux transactions d'une même carte, donc jamais
  plus de 5 par minute. Sans cela, la règle « rafale » se déclencherait sur du trafic normal.
- Montant honnête : moyenne x facteur borné entre 0,2 et 3 (jamais proche de 10 x la moyenne).
- Fraudes injectées : `montant_anormal` (12 à 20 x la moyenne), `rafale` (7 transactions
  en 30 s) et `commercant_risque` (T24 : montant honnête chez un commerçant surveillé, si la
  liste est fournie). Les commerçants étant tirés au hasard parmi les 100, les transactions
  honnêtes passent aussi chez les commerçants surveillés (étiquette `aucune`).
  `voyage_impossible` relève de T40.
- `tx_id` aléatoire (uuid4), jamais un compteur : après un redémarrage, un compteur
  repartirait de zéro et le MERGE de Bronze ignorerait des transactions.
"""
import csv
import heapq
import itertools
import random
import uuid
from datetime import datetime, timezone
from typing import NamedTuple

from pseudonymisation import pseudonymiser

NB_CARTES = 500
NB_COMMERCANTS = 100
INTERVALLE_MIN_S = 15      # entre deux transactions honnêtes d'une même carte
TX_PAR_SECONDE_MIN = 20    # exigence de l'énoncé
FACTEUR_FRAUDE = (12.0, 20.0)
FACTEUR_HONNETE = (0.2, 3.0)
GRAINE_PROFILS = 42        # profils de cartes identiques à chaque démarrage


class Carte(NamedTuple):
    pseudo: str       # carte_id envoyé dans Kafka (le numéro en clair n'est jamais conservé)
    moyenne: float    # montant moyen de base, en MAD
    ville: str        # ville d'attache


def charger_villes(chemin: str) -> list:
    """Lit villes.csv (colonnes ville, lat, lon) et retourne les noms des villes."""
    with open(chemin, newline="", encoding="utf-8") as f:
        lignes = list(csv.DictReader(f))
    if not lignes or set(lignes[0]) != {"ville", "lat", "lon"}:
        raise ValueError(f"{chemin} : colonnes attendues ville, lat, lon")
    return [ligne["ville"] for ligne in lignes]


def charger_commercants(chemin: str) -> list:
    """Lit commercants_surveilles.csv (colonne commercant_id) et retourne la liste des identifiants."""
    with open(chemin, newline="", encoding="utf-8") as f:
        lignes = list(csv.DictReader(f))
    if lignes and set(lignes[0]) != {"commercant_id"}:
        raise ValueError(f"{chemin} : colonne attendue commercant_id")
    ids = sorted({ligne["commercant_id"].strip() for ligne in lignes})
    for ident in ids:
        if not (ident.startswith("M-") and ident[2:].isdigit() and len(ident) == 5
                and 1 <= int(ident[2:]) <= NB_COMMERCANTS):
            raise ValueError(f"{chemin} : commerçant inconnu {ident!r} (M-001 à M-{NB_COMMERCANTS:03d})")
    return ids


def horodatage(t: float) -> str:
    """ISO 8601 UTC, millisecondes, suffixe Z (contrat)."""
    return datetime.fromtimestamp(t, timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


class Generateur:
    def __init__(self, villes, secret, tx_par_seconde=25, intervalle_montant_s=20.0,
                 intervalle_rafale_s=30.0, rafale_nb_tx=7, rafale_duree_s=30.0, rng=None,
                 commercants_surveilles=(), intervalle_commercant_s=20.0):
        intervalle_moyen = NB_CARTES / tx_par_seconde
        if not (TX_PAR_SECONDE_MIN <= tx_par_seconde and intervalle_moyen > INTERVALLE_MIN_S):
            raise ValueError(
                f"TX_PAR_SECONDE={tx_par_seconde} invalide : il faut au moins {TX_PAR_SECONDE_MIN} "
                f"et au plus {NB_CARTES / INTERVALLE_MIN_S:.1f} (15 s minimum entre deux transactions d'une carte)")
        if rafale_nb_tx < 6:
            raise ValueError("une rafale doit compter plus de 5 transactions")
        self.villes = list(villes)
        self.intervalle_moyen = intervalle_moyen
        self.intervalle_montant_s = intervalle_montant_s
        self.intervalle_rafale_s = intervalle_rafale_s
        self.rafale_nb_tx = rafale_nb_tx
        self.rafale_duree_s = rafale_duree_s
        self.commercants_surveilles = list(commercants_surveilles)
        self.intervalle_commercant_s = intervalle_commercant_s
        self.rng = rng or random.Random()      # événements : non déterministe, sauf en test

        rp = random.Random(GRAINE_PROFILS)
        self.cartes = [
            Carte(pseudonymiser(f"C-{i:04d}", secret), round(rp.uniform(100, 500), 2), rp.choice(self.villes))
            for i in range(1, NB_CARTES + 1)
        ]
        self._file = []
        self._seq = itertools.count()

    # --- planification -------------------------------------------------------------------
    def _planifier(self, echeance, genre, idx=None):
        heapq.heappush(self._file, (echeance, next(self._seq), genre, idx))

    def demarrer(self, t0: float):
        """Étale la première transaction de chaque carte sur un intervalle moyen."""
        for idx in range(NB_CARTES):
            self._planifier(t0 + self.rng.uniform(0, self.intervalle_moyen), "honnete", idx)
        self._planifier(t0 + self.rng.expovariate(1 / self.intervalle_montant_s), "montant")
        self._planifier(t0 + self.rng.expovariate(1 / self.intervalle_rafale_s), "rafale")
        if self.commercants_surveilles:
            self._planifier(t0 + self.rng.expovariate(1 / self.intervalle_commercant_s), "commercant")

    def prochaine_echeance(self) -> float:
        return self._file[0][0]

    def evenements_dus(self, maintenant: float):
        """Produit toutes les transactions dont l'échéance est atteinte."""
        while self._file and self._file[0][0] <= maintenant:
            _, _, genre, idx = heapq.heappop(self._file)
            if genre == "honnete":
                yield self._honnete(maintenant, idx)
                attente = INTERVALLE_MIN_S + self.rng.expovariate(1 / (self.intervalle_moyen - INTERVALLE_MIN_S))
                self._planifier(maintenant + attente, "honnete", idx)
            elif genre == "montant":
                yield self._montant_anormal(maintenant, self.rng.randrange(NB_CARTES))
                self._planifier(maintenant + self.rng.expovariate(1 / self.intervalle_montant_s), "montant")
            elif genre == "commercant":
                yield self._commercant_risque(maintenant, self.rng.randrange(NB_CARTES))
                self._planifier(maintenant + self.rng.expovariate(1 / self.intervalle_commercant_s), "commercant")
            elif genre == "rafale":
                idx_rafale = self.rng.randrange(NB_CARTES)
                pas = self.rafale_duree_s / (self.rafale_nb_tx - 1)
                for k in range(self.rafale_nb_tx):
                    self._planifier(maintenant + k * pas, "rafale_tx", idx_rafale)
                self._planifier(maintenant + self.rng.expovariate(1 / self.intervalle_rafale_s), "rafale")
            else:  # rafale_tx
                yield self._rafale(maintenant, idx)

    # --- construction des messages -------------------------------------------------------
    def _transaction(self, maintenant, carte, montant, fraude, commercant=None):
        return {
            "tx_id": "T-" + uuid.uuid4().hex[:12],
            "carte_id": carte.pseudo,
            "montant": montant,
            "ville": carte.ville,
            "commercant_id": commercant or f"M-{self.rng.randint(1, NB_COMMERCANTS):03d}",
            "timestamp": horodatage(maintenant),
            "fraude_injectee": fraude,
        }

    def _montant_honnete(self, carte):
        bas, haut = FACTEUR_HONNETE
        return round(carte.moyenne * min(haut, max(bas, self.rng.lognormvariate(0, 0.4))), 2)

    def _honnete(self, maintenant, idx):
        carte = self.cartes[idx]
        return self._transaction(maintenant, carte, self._montant_honnete(carte), "aucune")

    def _montant_anormal(self, maintenant, idx):
        carte = self.cartes[idx]
        montant = round(carte.moyenne * self.rng.uniform(*FACTEUR_FRAUDE), 2)
        return self._transaction(maintenant, carte, montant, "montant_anormal")

    def _rafale(self, maintenant, idx):
        carte = self.cartes[idx]
        return self._transaction(maintenant, carte, self._montant_honnete(carte), "rafale")

    def _commercant_risque(self, maintenant, idx):
        carte = self.cartes[idx]
        return self._transaction(maintenant, carte, self._montant_honnete(carte), "commercant_risque",
                                 commercant=self.rng.choice(self.commercants_surveilles))
