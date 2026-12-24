"""Magasin du tableau de bord (T36) : dédoublonnage, lien alerte -> transaction, compteurs, courbe.

  docker compose exec dashboard python -m unittest discover -s tests -v
Logique pure : ni Kafka, ni Cassandra, ni Streamlit.
"""
import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from magasin import (REGLES, Magasin, derniere_minute, dernieres, fenetre_active,  # noqa: E402
                     latence_mediane, par_intervalle, par_regle, regles_actives)

T0 = datetime(2026, 12, 22, 15, 35, 0, tzinfo=timezone.utc)


def iso(moment):
    return moment.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def transaction(tx_id, moment, carte="a" * 16, montant=100.0):
    return {"tx_id": tx_id, "carte_id": carte, "montant": montant, "ville": "Tanger",
            "commercant_id": "M-013", "timestamp": iso(moment), "fraude_injectee": "aucune"}


def alerte(tx_id, regle, moment):
    return {"tx_id": tx_id, "regle": regle, "score": 1.0, "timestamp_alerte": iso(moment)}


class TestMagasin(unittest.TestCase):
    def setUp(self):
        self.maintenant = T0 + timedelta(minutes=30)
        self.m = Magasin(taille_tampon=3, horloge=lambda: self.maintenant)

    def test_alerte_reemise_comptee_une_fois(self):
        self.assertTrue(self.m.ajouter_alerte(alerte("T-1", "rafale", T0)))
        self.assertFalse(self.m.ajouter_alerte(alerte("T-1", "rafale", T0 + timedelta(seconds=9))))
        df = self.m.alertes()
        self.assertEqual(len(df), 1)
        self.assertEqual(df.iloc[0]["timestamp_alerte"], T0)          # la première reçue est gardée
        self.assertEqual(self.m.doublons, 1)                            # et le doublon est compté à part

    def test_un_paiement_plusieurs_regles(self):
        self.m.ajouter_alerte(alerte("T-1", "montant_anormal", T0))
        self.m.ajouter_alerte(alerte("T-1", "commercant_risque", T0))
        self.assertEqual(par_regle(self.m.alertes())["montant_anormal"], 1)
        self.assertEqual(par_regle(self.m.alertes())["commercant_risque"], 1)

    def test_lien_transaction_puis_alerte(self):
        """Cas normal en direct : la transaction arrive, son alerte 1,2 s plus tard."""
        self.m.ajouter_transaction(transaction("T-1", T0, montant=4851.8))
        self.m.ajouter_alerte(alerte("T-1", "montant_anormal", T0 + timedelta(seconds=1.2)))
        ligne = self.m.alertes().iloc[0]
        self.assertEqual((ligne["carte_id"], ligne["montant"], ligne["ville"]), ("a" * 16, 4851.8, "Tanger"))
        self.assertAlmostEqual(ligne["latence_s"], 1.2)

    def test_lien_alerte_puis_transaction(self):
        """Au démarrage : les alertes sont relues d'abord, leurs transactions ensuite."""
        self.m.ajouter_alerte(alerte("T-1", "rafale", T0 + timedelta(seconds=2)))
        self.assertTrue(self.m.alertes()["carte_id"].isna().all())
        self.m.ajouter_transaction(transaction("T-1", T0))
        self.assertEqual(self.m.alertes().iloc[0]["carte_id"], "a" * 16)

    def test_tampon_borne(self):
        """Les transactions sans alerte sortent du tampon : une alerte trop tardive reste sans carte."""
        for k in range(5):
            self.m.ajouter_transaction(transaction(f"T-{k}", T0))
        self.m.ajouter_alerte(alerte("T-0", "rafale", T0))     # sortie du tampon (3 places)
        self.m.ajouter_alerte(alerte("T-4", "rafale", T0))
        df = self.m.alertes().set_index("tx_id")
        self.assertTrue(df["carte_id"].isna()["T-0"])
        self.assertEqual(df.loc["T-4", "carte_id"], "a" * 16)
        self.assertEqual(len(self.m._tampon), 2)                # T-4 est passée dans les alertées

    def test_message_illisible(self):
        self.assertFalse(self.m.ajouter_alerte({"regle": "rafale"}))
        self.m.ajouter_transaction({"montant": 1.0})
        self.assertEqual(self.m.illisibles, 2)
        self.assertEqual(len(self.m.alertes()), 0)

    def test_derniere_minute_et_reference(self):
        """3 alertes dans la dernière minute ; 30 dans les 15 minutes d'avant : 2 par minute."""
        for k in range(3):
            self.m.ajouter_alerte(alerte(f"N-{k}", "rafale", self.maintenant - timedelta(seconds=10 + k)))
        for k in range(30):
            self.m.ajouter_alerte(alerte(f"A-{k}", "rafale", self.maintenant - timedelta(minutes=2, seconds=k * 20)))
        self.m.ajouter_alerte(alerte("V-0", "rafale", self.maintenant - timedelta(minutes=20)))   # trop vieille
        d = derniere_minute(self.m.alertes(), self.maintenant)
        self.assertEqual(d["valeur"], 3)
        self.assertAlmostEqual(d["reference"], 2.0)

    def test_latence_mediane_recente(self):
        for k, latence in enumerate([0.8, 1.0, 3.0]):
            moment = self.maintenant - timedelta(minutes=1)
            self.m.ajouter_transaction(transaction(f"T-{k}", moment - timedelta(seconds=latence)))
            self.m.ajouter_alerte(alerte(f"T-{k}", "montant_anormal", moment))
        self.assertAlmostEqual(latence_mediane(self.m.alertes(), self.maintenant), 1.0)
        self.assertIsNone(latence_mediane(self.m.alertes(), self.maintenant + timedelta(hours=1)))

    def test_par_intervalle_avec_zeros(self):
        """Grille complète : chaque minute et chaque règle, même sans alerte."""
        self.m.ajouter_alerte(alerte("T-1", "rafale", T0 + timedelta(seconds=10)))
        self.m.ajouter_alerte(alerte("T-2", "rafale", T0 + timedelta(minutes=2, seconds=5)))
        g = par_intervalle(self.m.alertes(), T0, T0 + timedelta(minutes=2, seconds=30), "1min")
        self.assertEqual(len(g), 3 * len(REGLES))
        rafale = g[g["regle"] == "rafale"].set_index("debut")["alertes"].tolist()
        self.assertEqual(rafale, [1, 0, 1])
        self.assertEqual(g["alertes"].sum(), 2)

    def test_dernieres_plus_recente_en_premier(self):
        for k in range(25):
            self.m.ajouter_alerte(alerte(f"T-{k}", "rafale", T0 + timedelta(seconds=k)))
        d = dernieres(self.m.alertes())
        self.assertEqual(len(d), 20)
        self.assertEqual(d.iloc[0]["tx_id"], "T-24")

    def test_debit(self):
        for k in range(50):
            self.m.ajouter_transaction(transaction(f"T-{k}", T0))
        self.assertEqual(self.m.debit_tx_s(), 5.0)          # 50 en 10 s
        self.maintenant += timedelta(seconds=11)
        self.assertEqual(self.m.debit_tx_s(), 0.0)


    def test_transactions_par_minute(self):
        self.m.ajouter_transaction(transaction("T-1", T0 + timedelta(seconds=5)))
        self.m.ajouter_transaction(transaction("T-2", T0 + timedelta(seconds=50)))
        self.m.ajouter_transaction(transaction("T-3", T0 + timedelta(minutes=3)))
        self.assertEqual(self.m.transactions_entre(T0 - timedelta(minutes=1), T0), 2)   # minute 15:35
        self.assertEqual(self.m.transactions_entre(T0 - timedelta(minutes=1), T0 + timedelta(minutes=5)), 3)
        self.assertEqual(self.m.transactions_entre(T0, T0 + timedelta(minutes=5)), 1)

    def test_fenetre_en_direct(self):
        self.m.ajouter_alerte(alerte("T-1", "rafale", self.maintenant - timedelta(minutes=2)))
        debut, fin, direct = fenetre_active(self.m.alertes(), self.maintenant)
        self.assertTrue(direct)
        self.assertEqual((debut, fin), (self.maintenant - timedelta(minutes=15), self.maintenant))

    def test_fenetre_derniere_activite(self):
        # Dernière alerte il y a 30 min : on montre les 15 minutes qui finissent à cette alerte.
        self.m.ajouter_alerte(alerte("T-1", "rafale", T0 + timedelta(seconds=20)))
        debut, fin, direct = fenetre_active(self.m.alertes(), self.maintenant)
        self.assertFalse(direct)
        self.assertEqual(fin, T0 + timedelta(minutes=1))
        self.assertEqual(debut, T0 - timedelta(minutes=14))

    def test_fenetre_flux_actif_sans_alerte_recente(self):
        # Le flux vient de reprendre, aucune alerte encore : on montre le présent, pas l'ancienne activité.
        self.m.ajouter_alerte(alerte("T-1", "rafale", T0 + timedelta(seconds=20)))
        debut, fin, direct = fenetre_active(self.m.alertes(), self.maintenant, flux_actif=True)
        self.assertTrue(direct)
        self.assertEqual(fin, self.maintenant)

    def test_regles_actives(self):
        self.m.ajouter_alerte(alerte("T-1", "rafale", T0))
        self.m.ajouter_alerte(alerte("T-2", "montant_anormal", T0))
        self.assertEqual(regles_actives(self.m.alertes()), ["montant_anormal", "rafale"])


if __name__ == "__main__":
    unittest.main()
