"""Silver -> Gold (T28) : indicateurs par ville, moyenne par carte, fenêtre, exclusion, relance.

  docker compose exec spark spark-submit /opt/paytanja/batch/tests/test_silver_vers_gold.py
Utilise un entrepôt temporaire : les vraies tables ne sont jamais touchées.
"""
import sys
import tempfile
import unittest
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

try:
    from pyspark.sql import SparkSession
except ImportError:
    raise unittest.SkipTest("PySpark absent : lancer ce test dans le conteneur spark")

BATCH = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(BATCH / "iceberg"), str(BATCH / "jobs")]
from creer_tables import creer_tables  # noqa: E402
from silver_vers_gold import ALERTES, KPI, MOYENNE, SILVER, executer  # noqa: E402

J = date(2026, 12, 19)
A, B = "a" * 16, "b" * 16
n = iter(range(1, 10**6))


def tx(carte=A, montant=100.0, ville="Tanger", jour=J, fraude="aucune"):
    moment = datetime.combine(jour, datetime.min.time()) + timedelta(hours=10)
    return {"tx_id": f"T-{next(n):012x}", "carte_id": carte, "montant": montant, "ville": ville,
            "commercant_id": "M-013", "timestamp": moment, "fraude_injectee": fraude,
            "ingested_at": moment + timedelta(seconds=1), "jour": jour}


class TestSilverVersGold(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dossier = tempfile.TemporaryDirectory()
        cls.spark = (SparkSession.builder.master("local[2]").appName("test-gold")
                     .config("spark.sql.catalog.lakehouse.warehouse", f"file://{cls.dossier.name}")
                     .getOrCreate())
        cls.spark.sparkContext.setLogLevel("OFF")
        creer_tables(cls.spark)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.dossier.cleanup()

    def setUp(self):
        for table in (SILVER, ALERTES, KPI, MOYENNE):
            self.spark.sql(f"DELETE FROM {table}")

    def ecrire(self, table, lignes):
        schema = self.spark.table(table).schema
        self.spark.createDataFrame([[l.get(c.name) for c in schema] for l in lignes], schema) \
            .writeTo(table).append()

    def alerte(self, t, regle):
        self.ecrire(ALERTES, [{"tx_id": t["tx_id"], "regle": regle, "score": 1.0,
                               "timestamp_alerte": t["ingested_at"], "ingested_at": t["ingested_at"]}])

    def moyennes(self):
        return {l.carte_id: l for l in self.spark.table(MOYENNE).collect()}

    def kpi(self, jour=J):
        return {l.ville: l for l in self.spark.table(KPI).where(f"jour = DATE'{jour}'").collect()}

    def test_kpi_par_ville(self):
        t1, t2, t3 = tx(montant=100.0), tx(montant=50.25), tx(ville="Rabat", montant=10.0)
        self.ecrire(SILVER, [t1, t2, t3])
        self.alerte(t1, "rafale"); self.alerte(t1, "commercant_risque"); self.alerte(t3, "rafale")
        self.alerte({"tx_id": "T-ffffffffffff", "ingested_at": t1["ingested_at"]}, "rafale")  # pas dans Silver
        executer(self.spark, J)
        k = self.kpi()
        self.assertEqual(set(k), {"Tanger", "Rabat"})
        self.assertEqual((k["Tanger"].nb_transactions, k["Tanger"].montant_total), (2, Decimal("150.25")))
        self.assertEqual((k["Tanger"].nb_alertes_rafale, k["Tanger"].nb_alertes_commercant_risque,
                          k["Tanger"].nb_alertes_montant_anormal, k["Tanger"].nb_alertes_voyage_impossible),
                         (1, 1, 0, 0))
        self.assertEqual(k["Rabat"].nb_alertes_rafale, 1)

    def test_moyenne_par_carte(self):
        self.ecrire(SILVER, [tx(A, 100.0), tx(A, 300.0), tx(B, 50.0)])
        executer(self.spark, J)
        m = self.moyennes()
        self.assertEqual((m[A].moyenne_montant, m[A].nb_transactions, m[A].date_calcul), (200.0, 2, J))
        self.assertEqual(m[B].moyenne_montant, 50.0)

    def test_fraude_signalee_exclue(self):
        fraude = tx(A, 90000.0)
        self.ecrire(SILVER, [tx(A, 100.0), tx(A, 300.0), fraude])
        self.alerte(fraude, "montant_anormal")
        executer(self.spark, J)
        self.assertEqual((self.moyennes()[A].moyenne_montant, self.moyennes()[A].nb_transactions), (200.0, 2))

    def test_autres_alertes_gardees(self):
        """Seule « montant anormal » est exclue : une rafale reste un vrai paiement de la carte."""
        t = tx(A, 300.0)
        self.ecrire(SILVER, [tx(A, 100.0), t])
        self.alerte(t, "rafale")
        executer(self.spark, J)
        self.assertEqual(self.moyennes()[A].moyenne_montant, 200.0)

    def test_fraude_injectee_ignoree(self):
        self.ecrire(SILVER, [tx(A, 100.0), tx(A, 300.0, fraude="montant_anormal")])
        executer(self.spark, J)
        self.assertEqual(self.moyennes()[A].moyenne_montant, 200.0)

    def test_fraude_non_signalee_mediane(self):
        """Une fraude sans alerte (règles arrêtées) reste dans l'historique : la médiane l'ignore.
        Avec une moyenne, la référence passerait de 110 à 2 332,50 et la fraude suivante passerait."""
        self.ecrire(SILVER, [tx(A, 100.0), tx(A, 110.0), tx(A, 120.0), tx(A, 9000.0)])
        executer(self.spark, J)
        self.assertEqual((self.moyennes()[A].moyenne_montant, self.moyennes()[A].nb_transactions), (115.0, 4))

    def test_fenetre_30_jours(self):
        self.ecrire(SILVER, [tx(A, 100.0, jour=J - timedelta(days=29)), tx(A, 9999.0, jour=J - timedelta(days=30)),
                             tx(A, 7777.0, jour=J + timedelta(days=1)), tx(B, 40.0, jour=J - timedelta(days=30))])
        executer(self.spark, J)
        m = self.moyennes()
        self.assertEqual((m[A].moyenne_montant, m[A].nb_transactions), (100.0, 1))
        self.assertNotIn(B, m)   # aucune transaction dans la fenêtre : pas de ligne, donc pas d'alerte

    def test_table_remplacee_en_entier(self):
        self.ecrire(SILVER, [tx(A, 100.0, jour=J - timedelta(days=40)), tx(B, 50.0)])
        self.ecrire(MOYENNE, [{"carte_id": A, "moyenne_montant": 1.0, "nb_transactions": 1,
                               "date_calcul": J - timedelta(days=1)}])
        executer(self.spark, J)
        self.assertEqual(set(self.moyennes()), {B})
        self.assertEqual({l.date_calcul for l in self.moyennes().values()}, {J})

    def test_relance_identique(self):
        self.ecrire(SILVER, [tx(A, 100.0), tx(B, 50.0, ville="Fes")])
        executer(self.spark, J)
        avant = (sorted(map(tuple, self.spark.table(KPI).collect())), sorted(map(tuple, self.spark.table(MOYENNE).collect())))
        executer(self.spark, J)
        apres = (sorted(map(tuple, self.spark.table(KPI).collect())), sorted(map(tuple, self.spark.table(MOYENNE).collect())))
        self.assertEqual(avant, apres)

    def test_autres_jours_kpi_intacts(self):
        veille = J - timedelta(days=1)
        self.ecrire(SILVER, [tx(A, 100.0, jour=veille), tx(A, 200.0)])
        executer(self.spark, veille)
        executer(self.spark, J)
        self.assertEqual(self.kpi(veille)["Tanger"].nb_transactions, 1)
        self.assertEqual(self.kpi(J)["Tanger"].nb_transactions, 1)

    def test_jour_ancien_ne_recule_pas_la_moyenne(self):
        veille = J - timedelta(days=1)
        self.ecrire(SILVER, [tx(A, 100.0, jour=veille), tx(A, 300.0)])
        executer(self.spark, J)
        bilan = executer(self.spark, veille)
        self.assertIn("inchangée", bilan["moyenne_carte"])
        self.assertEqual(self.moyennes()[A].date_calcul, J)
        self.assertEqual(self.kpi(veille)["Tanger"].nb_transactions, 1)   # les KPI du jour sont bien faits


if __name__ == "__main__":
    unittest.main(warnings="ignore")
