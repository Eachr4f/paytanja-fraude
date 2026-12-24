"""Mémoire du tableau de bord (T36) : alertes dédoublonnées, reliées à leur transaction.

Logique pure, sans Kafka ni Streamlit : sources.py la remplit, app.py l'affiche, les tests la vérifient.
Formats : contrats/alerte.md et contrats/transaction.md.

- Une alerte par couple (tx_id, regle) : le topic `alertes` est publié « au moins une fois ».
  Comme dans Bronze, la première reçue est gardée.
- Une alerte ne contient pas la carte. Le magasin la relie à sa transaction (topic `transactions`)
  par tx_id, pour afficher la carte, le montant, la ville et la latence.
- Mémoire bornée : seules les transactions alertées sont gardées, plus un tampon des plus récentes
  (une alerte arrive quelques secondes après sa transaction).
"""
import threading
from collections import Counter, OrderedDict, deque
from datetime import datetime, timedelta, timezone

import pandas as pd

REGLES = ("montant_anormal", "rafale", "commercant_risque", "voyage_impossible")   # contrats/alerte.md
COLONNES = ["tx_id", "regle", "score", "timestamp_alerte", "carte_id", "montant", "ville",
            "commercant_id", "timestamp_tx", "latence_s"]
TAMPON_TX = 50_000          # environ 33 minutes à 25 tx/s
FENETRE_DEBIT_S = 10        # débit affiché : transactions reçues ces 10 dernières secondes


def lire_horodatage(texte):
    """ISO 8601 UTC du contrat (« 2026-12-07T10:15:30.123Z ») -> datetime UTC, ou None si illisible."""
    try:
        moment = datetime.fromisoformat(str(texte).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None
    return moment if moment.tzinfo else moment.replace(tzinfo=timezone.utc)


class Magasin:
    def __init__(self, taille_tampon=TAMPON_TX, horloge=lambda: datetime.now(timezone.utc)):
        self._verrou = threading.Lock()
        self._horloge = horloge
        self._taille_tampon = taille_tampon
        self._alertes = {}                  # (tx_id, regle) -> alerte
        self._tx_alertees = {}              # tx_id -> transaction d'une alerte
        self._tampon = OrderedDict()        # tx_id -> transaction récente, pas encore alertée
        self._en_attente = set()            # tx_id alertés dont la transaction n'est pas encore lue
        self._arrivees_tx = deque()         # heures de réception, pour le débit
        self._tx_par_minute = Counter()     # minute de la transaction (heure d'événement) -> nombre
        self.derniere_alerte_recue = None
        self.derniere_tx_recue = None
        self.illisibles = 0                 # messages sans clé ou au JSON invalide
        self.doublons = 0                   # alertes reçues une deuxième fois, non comptées

    # --- remplissage (fils Kafka) ---------------------------------------------------------
    def ajouter_alerte(self, message: dict) -> bool:
        """Retourne False si l'alerte est un doublon ou illisible."""
        tx_id, regle = message.get("tx_id"), message.get("regle")
        if not tx_id or not regle:
            self.illisibles += 1
            return False
        with self._verrou:
            self.derniere_alerte_recue = self._horloge()
            if (tx_id, regle) in self._alertes:
                self.doublons += 1
                return False
            self._alertes[(tx_id, regle)] = {
                "tx_id": tx_id, "regle": regle, "score": message.get("score"),
                "timestamp_alerte": lire_horodatage(message.get("timestamp_alerte"))}
            if tx_id in self._tampon:
                self._tx_alertees[tx_id] = self._tampon.pop(tx_id)
            elif tx_id not in self._tx_alertees:
                self._en_attente.add(tx_id)
            return True

    def ajouter_transaction(self, message: dict):
        tx_id = message.get("tx_id")
        if not tx_id:
            self.illisibles += 1
            return
        tx = {"carte_id": message.get("carte_id"), "montant": message.get("montant"),
              "ville": message.get("ville"), "commercant_id": message.get("commercant_id"),
              "timestamp_tx": lire_horodatage(message.get("timestamp"))}
        with self._verrou:
            maintenant = self._horloge()
            self.derniere_tx_recue = maintenant
            self._arrivees_tx.append(maintenant)
            if tx["timestamp_tx"] is not None:
                self._tx_par_minute[tx["timestamp_tx"].replace(second=0, microsecond=0)] += 1
            if tx_id in self._en_attente:
                self._en_attente.discard(tx_id)
                self._tx_alertees[tx_id] = tx
            elif tx_id not in self._tx_alertees:
                self._tampon[tx_id] = tx
                self._tampon.move_to_end(tx_id)
                while len(self._tampon) > self._taille_tampon:
                    self._tampon.popitem(last=False)

    # --- lecture (page) -------------------------------------------------------------------
    def alertes(self) -> pd.DataFrame:
        """Toutes les alertes, une ligne par (tx_id, regle), avec leur transaction si elle est connue."""
        with self._verrou:
            lignes = [{**a, **self._tx_alertees.get(a["tx_id"], {})} for a in self._alertes.values()]
        df = pd.DataFrame(lignes, columns=COLONNES)
        for col in ("timestamp_alerte", "timestamp_tx"):
            df[col] = pd.to_datetime(df[col], utc=True)
        df["montant"] = pd.to_numeric(df["montant"])
        df["latence_s"] = (df["timestamp_alerte"] - df["timestamp_tx"]).dt.total_seconds()
        return df

    def transactions_entre(self, debut, fin) -> int:
        """Transactions dont l'heure (minute) est dans ]debut, fin], d'après le topic `transactions`."""
        with self._verrou:
            return sum(n for minute, n in self._tx_par_minute.items() if debut < minute <= fin)

    def debit_tx_s(self) -> float:
        """Transactions reçues par seconde, sur les FENETRE_DEBIT_S dernières secondes."""
        with self._verrou:
            limite = self._horloge() - timedelta(seconds=FENETRE_DEBIT_S)
            while self._arrivees_tx and self._arrivees_tx[0] < limite:
                self._arrivees_tx.popleft()
            return len(self._arrivees_tx) / FENETRE_DEBIT_S


# --- calculs affichés (fonctions pures sur le tableau des alertes) ---------------------------
def dans_periode(df: pd.DataFrame, debut, fin) -> pd.DataFrame:
    t = df["timestamp_alerte"]
    garde = t <= fin if debut is None else (t > debut) & (t <= fin)
    return df[garde]


def par_regle(df: pd.DataFrame) -> dict:
    """Nombre d'alertes par règle, les 4 règles toujours présentes (0 si aucune)."""
    comptes = df["regle"].value_counts()
    return {r: int(comptes.get(r, 0)) for r in REGLES}


def derniere_minute(df: pd.DataFrame, maintenant) -> dict:
    """Alertes de la dernière minute, et moyenne par minute des 15 minutes d'avant (la référence)."""
    t = df["timestamp_alerte"]
    une = maintenant - timedelta(minutes=1)
    avant = ((t > une - timedelta(minutes=15)) & (t <= une)).sum()
    return {"valeur": int(((t > une) & (t <= maintenant)).sum()), "reference": avant / 15}


def latence_mediane(df: pd.DataFrame, maintenant, minutes=5):
    """Médiane de (heure de l'alerte - heure de la transaction), en s, sur les dernières minutes.
    None si aucune alerte récente n'a sa transaction connue."""
    t = df["timestamp_alerte"]
    recentes = df[(t > maintenant - timedelta(minutes=minutes)) & (t <= maintenant)]["latence_s"].dropna()
    return None if recentes.empty else float(recentes.median())


def par_intervalle(df: pd.DataFrame, debut, fin, pas: str) -> pd.DataFrame:
    """Alertes par intervalle et par règle, intervalles vides compris (une barre à 0 reste une barre).
    Colonnes : debut, regle, alertes."""
    if debut is None:
        debut = df["timestamp_alerte"].min() if not df.empty else fin
    bornes = pd.date_range(pd.Timestamp(debut).floor(pas), pd.Timestamp(fin).floor(pas), freq=pas)
    grille = pd.MultiIndex.from_product([bornes, REGLES], names=["debut", "regle"])
    choisis = dans_periode(df, debut, fin)
    comptes = (choisis.assign(debut=choisis["timestamp_alerte"].dt.floor(pas))
               .groupby(["debut", "regle"]).size())
    return comptes.reindex(grille, fill_value=0).rename("alertes").reset_index()


def fenetre_active(df: pd.DataFrame, maintenant, duree=timedelta(minutes=15), flux_actif=False):
    """Période affichée : les `duree` dernières minutes si le flux tourne ou s'il y a eu une alerte
    récente ; sinon les `duree` minutes qui finissent à la dernière alerte (flux arrêté : l'écran
    n'ouvre pas sur des zéros). Retourne (debut, fin, en_direct)."""
    recentes = df["timestamp_alerte"] > maintenant - duree
    if flux_actif or df.empty or recentes.any():
        return maintenant - duree, maintenant, True
    fin = pd.Timestamp(df["timestamp_alerte"].max()).ceil("min").to_pydatetime()
    return fin - duree, fin, False


def regles_actives(df: pd.DataFrame) -> list:
    """Règles qui ont émis au moins une alerte, dans l'ordre du contrat."""
    presentes = set(df["regle"])
    return [r for r in REGLES if r in presentes]


def dernieres(df: pd.DataFrame, n=20) -> pd.DataFrame:
    return df.sort_values("timestamp_alerte", ascending=False, kind="stable").head(n)
