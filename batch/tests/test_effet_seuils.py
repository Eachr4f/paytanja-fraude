"""Effet des seuils (T35) : montant par seuil, rafale par seuil, fausse alerte sur carte calme.

  docker compose exec spark spark-submit /opt/paytanja/batch/tests/test_effet_seuils.py
Utilise un entrepôt temporaire : les vraies tables ne sont jamais touchées.
"""
import sys
import tempfile
import unittest
from datetime import date, datetime, timedelta
from pathlib import Path

try:
    from pyspark.sql import SparkSession
except ImportError:
    raise unittest.SkipTest("PySpark absent : lancer ce test dans le conteneur spark")

BATCH = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(BATCH / "iceberg"), str(BATCH / "evaluation")]
from creer_tables import creer_tables  # noqa: E402
from effet_seuils import MOYENNE, simuler_montant, simuler_rafale  # noqa: E402
from evaluation import SILVER  # noqa: E402

DEBUT, FIN = datetime(2026, 12, 22, 16, 0), datetime(2026, 12, 22, 17, 0)
A, B, C = "a" * 16, "b" * 16, "c" * 16
n = iter(range(1, 10**6))


def tx(moment, montant=100.0, fraude="aucune", carte=A):
    return {"tx_id": f"T-{next(n):012x}", "carte_id": carte, "montant": montant, "ville": "Tanger",
            "commercant_id": "M-013", "timestamp": moment, "fraude_injectee": fraude,
            "ingested_at": moment + timedelta(seconds=1), "jour": moment.date()}


class TestEffetSeuils(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dossier = tempfile.TemporaryDirectory()
        cls.spark = (SparkSession.builder.master("local[2]").appName("test-effet-seuils")
                     .config("spark.sql.catalog.lakehouse.warehouse", f"file://{cls.dossier.name}")
                     .getOrCreate())
        cls.spark.sparkContext.setLogLevel("OFF")
        creer_tables(cls.spark)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.dossier.cleanup()

    def setUp(self):
        for table in (SILVER, MOYENNE):
            self.spark.sql(f"DELETE FROM {table}")

    def ecrire(self, table, lignes):
        schema = self.spark.table(table).schema
        self.spark.createDataFrame([[l.get(c.name) for c in schema] for l in lignes], schema) \
            .writeTo(table).append()

    def test_montant_par_seuil(self):
        """Moyenne 100 : une fraude de 1 100 (x11) et un achat honnête de 600 (x6)."""
        t0 = DEBUT + timedelta(minutes=5)
        self.ecrire(MOYENNE, [{"carte_id": A, "moyenne_montant": 100.0, "nb_transactions": 10,
                               "date_calcul": date(2026, 12, 21)}])
        self.ecrire(SILVER, [tx(t0, 1100.0, "montant_anormal"), tx(t0, 600.0),
                             tx(t0, 5000.0, "montant_anormal", carte=B)])   # carte absente de Gold
        r = {l.seuil: l for l in simuler_montant(self.spark, DEBUT, FIN).collect()}
        self.assertEqual((r[5].vp, r[5].fp, r[5].fn), (1, 1, 1))     # x5 : l'achat honnête sonne
        self.assertEqual((r[10].vp, r[10].fp, r[10].fn), (1, 0, 1))
        self.assertEqual((r[12].vp, r[12].fp, r[12].fn), (0, 0, 2))  # x12 : la fraude x11 passe

    def test_rafale_par_seuil(self):
        """Carte A : 2 paiements honnêtes puis une rafale de 7 en 30 s (9 dans la minute au plus).
        Carte C : 4 paiements honnêtes à 15 s d'intervalle, aucune rafale."""
        t0 = DEBUT + timedelta(minutes=5)
        honnetes_a = [tx(t0 - timedelta(seconds=20)), tx(t0 - timedelta(seconds=10))]
        rafale = [tx(t0 + timedelta(seconds=5 * k), fraude="rafale") for k in range(7)]
        calme = [tx(t0 + timedelta(seconds=15 * k), carte=C) for k in range(4)]
        self.ecrire(SILVER, honnetes_a + rafale + calme)
        r = {l.seuil: l for l in simuler_rafale(self.spark, DEBUT, FIN).collect()}
        self.assertEqual((r[5].incidents, r[5].incidents_detectes), (1, 1))
        self.assertEqual(r[5].vp, 4)                   # 6e à 9e transaction de la minute
        self.assertEqual(r[5].fp_carte_calme, 0)
        self.assertEqual(r[3].fp_carte_calme, 1)       # 4 paiements honnêtes en 45 s : fausse alerte
        self.assertEqual(r[7].vp, 2)
        self.assertEqual(r[7].incidents_detectes, 1)   # pic de 9 > 7


if __name__ == "__main__":
    unittest.main(warnings="ignore")
