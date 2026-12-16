"""Tests du générateur de transactions (T11). Simulation sur horloge virtuelle, sans Kafka."""
import json
import random
import sys
import unittest
from collections import defaultdict
from datetime import datetime
from pathlib import Path

RACINE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(RACINE / "producteur"))
from generateur import Generateur, charger_commercants, charger_villes  # noqa: E402

SECRET = b"secret-de-test"
VILLES_CSV = str(RACINE / "reference" / "villes.csv")
COMMERCANTS_CSV = str(RACINE / "reference" / "commercants_surveilles.csv")
CHAMPS = ["tx_id", "carte_id", "montant", "ville", "commercant_id", "timestamp", "fraude_injectee"]
FRAUDES = {"aucune", "montant_anormal", "rafale"}


def simuler(duree_s, graine=1, **kw):
    """Fait tourner le générateur sur une horloge virtuelle ; retourne (générateur, transactions)."""
    gen = Generateur(charger_villes(VILLES_CSV), SECRET, rng=random.Random(graine), **kw)
    t0 = 1_800_000_000.0
    gen.demarrer(t0)
    txs, t = [], t0
    while t <= t0 + duree_s:
        txs.extend(gen.evenements_dus(t))
        t += 0.05
    return gen, txs


def secondes(tx):
    return datetime.fromisoformat(tx["timestamp"].replace("Z", "+00:00")).timestamp()


class TestGenerateur(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.gen, cls.txs = simuler(150)
        cls.villes = charger_villes(VILLES_CSV)
        cls.moyenne = {c.pseudo: c.moyenne for c in cls.gen.cartes}

    def test_villes_csv(self):
        self.assertEqual(self.villes, ["Tanger", "Casablanca", "Rabat", "Marrakech", "Agadir", "Fes"])

    def test_format_conforme_au_contrat(self):
        for tx in self.txs:
            self.assertEqual(list(tx), CHAMPS)
            self.assertRegex(tx["tx_id"], r"^T-[0-9a-f]{12}$")
            self.assertRegex(tx["carte_id"], r"^[0-9a-f]{16}$")
            self.assertIsInstance(tx["montant"], float)
            self.assertGreater(tx["montant"], 0)
            self.assertIn(tx["ville"], self.villes)
            self.assertRegex(tx["commercant_id"], r"^M-(0[0-9][1-9]|0[1-9]0|100)$")
            self.assertRegex(tx["timestamp"], r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z$")
            self.assertIn(tx["fraude_injectee"], FRAUDES)
            json.dumps(tx)

    def test_aucun_numero_de_carte_en_clair(self):
        self.assertFalse(any(tx["carte_id"].startswith("C-") for tx in self.txs))

    def test_500_cartes_100_commercants_6_villes(self):
        self.assertEqual(len({tx["carte_id"] for tx in self.txs}), 500)
        self.assertEqual(len({tx["commercant_id"] for tx in self.txs}), 100)
        self.assertEqual({tx["ville"] for tx in self.txs}, set(self.villes))

    def test_debit_au_moins_20_tx_par_seconde(self):
        stable = [tx for tx in self.txs if secondes(tx) >= 1_800_000_000 + 30]
        self.assertGreaterEqual(len(stable) / 120, 20)

    def test_trafic_honnete_jamais_plus_de_5_par_minute(self):
        par_carte = defaultdict(list)
        for tx in self.txs:
            if tx["fraude_injectee"] == "aucune":
                par_carte[tx["carte_id"]].append(secondes(tx))
        cartes_rafale = {tx["carte_id"] for tx in self.txs if tx["fraude_injectee"] == "rafale"}
        for carte, ts in par_carte.items():
            if carte in cartes_rafale:
                continue   # les transactions d'une carte en rafale se mélangent à ses transactions honnêtes
            ts.sort()
            for i in range(len(ts) - 1):
                self.assertGreaterEqual(ts[i + 1] - ts[i], 14.998)
            for i in range(len(ts)):
                self.assertLessEqual(sum(1 for t in ts if ts[i] <= t <= ts[i] + 60), 5)

    def test_montants_honnetes_loin_du_seuil(self):
        for tx in self.txs:
            ratio = tx["montant"] / self.moyenne[tx["carte_id"]]
            if tx["fraude_injectee"] == "montant_anormal":
                self.assertGreaterEqual(ratio, 12 - 0.01)
            else:
                self.assertLessEqual(ratio, 3 + 0.01)

    def test_fraudes_montant_anormal_presentes(self):
        self.assertGreaterEqual(sum(tx["fraude_injectee"] == "montant_anormal" for tx in self.txs), 3)

    def test_rafale_7_transactions_en_30_secondes(self):
        par_carte = defaultdict(list)
        for tx in self.txs:
            if tx["fraude_injectee"] == "rafale":
                par_carte[tx["carte_id"]].append(secondes(tx))
        complete = False
        for ts in par_carte.values():
            ts.sort()
            for i in range(len(ts) - 6):
                if ts[i + 6] - ts[i] <= 30.2:
                    complete = True
        self.assertTrue(complete, "aucune rafale complète de 7 transactions en 30 s")

    def test_redemarrage_pas_de_collision_de_tx_id(self):
        _, txs_a = simuler(30, graine=1)
        _, txs_b = simuler(30, graine=2)
        self.assertFalse({t["tx_id"] for t in txs_a} & {t["tx_id"] for t in txs_b})

    def test_profils_identiques_apres_redemarrage(self):
        gen_a, _ = simuler(1, graine=1)
        gen_b, _ = simuler(1, graine=2)
        self.assertEqual(gen_a.cartes, gen_b.cartes)

    def test_debit_invalide_refuse(self):
        villes = charger_villes(VILLES_CSV)
        for tx in (19, 34):
            with self.assertRaises(ValueError):
                Generateur(villes, SECRET, tx_par_seconde=tx)


class TestCommercantRisque(unittest.TestCase):
    """T24 : fraudes injectées chez les commerçants surveillés."""

    @classmethod
    def setUpClass(cls):
        cls.surveilles = charger_commercants(COMMERCANTS_CSV)
        _, cls.txs = simuler(300, commercants_surveilles=cls.surveilles)

    def test_liste_du_depot(self):
        self.assertGreaterEqual(len(self.surveilles), 2)
        self.assertIn("M-077", self.surveilles)
        self.assertNotIn("M-001", self.surveilles)      # exemple de commerçant non surveillé

    def test_fraudes_toujours_chez_un_commercant_surveille(self):
        fraudes = [t for t in self.txs if t["fraude_injectee"] == "commercant_risque"]
        self.assertGreater(len(fraudes), 3)
        self.assertTrue(all(t["commercant_id"] in self.surveilles for t in fraudes))

    def test_transactions_honnetes_aussi_chez_les_surveilles(self):
        # nécessaire pour que la précision mesurée soit réaliste (cahier A9.2)
        honnetes = [t for t in self.txs if t["fraude_injectee"] == "aucune" and t["commercant_id"] in self.surveilles]
        self.assertGreater(len(honnetes), 0)

    def test_montants_des_fraudes_non_anormaux(self):
        moyenne = {c.pseudo: c.moyenne for c in simuler(1)[0].cartes}
        for t in self.txs:
            if t["fraude_injectee"] == "commercant_risque":
                self.assertLess(t["montant"], 4 * moyenne[t["carte_id"]])

    def test_sans_liste_aucune_fraude_commercant(self):
        _, txs = simuler(300)
        self.assertNotIn("commercant_risque", {t["fraude_injectee"] for t in txs})

    def test_chargement_refuse_un_commercant_inconnu(self):
        import tempfile
        with tempfile.NamedTemporaryFile("w", suffix=".csv", delete=False) as f:
            f.write("commercant_id\nM-777\n")
        with self.assertRaises(ValueError):
            charger_commercants(f.name)


if __name__ == "__main__":
    unittest.main()
