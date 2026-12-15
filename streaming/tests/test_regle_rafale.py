"""Cas limites de la règle « rafale » (T22).

  docker compose exec spark spark-submit /opt/paytanja/streaming/tests/test_regle_rafale.py
"""
import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

try:
    from pyspark.sql import SparkSession
except ImportError:
    raise unittest.SkipTest("PySpark absent : lancer ce test dans le conteneur spark")

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "spark"))
from regle_rafale import alertes_rafale, rafales  # noqa: E402

T0 = datetime(2026, 12, 15, 14, 3, 50, tzinfo=timezone.utc)


def serie(carte, decalages_s, debut=T0):
    """Transactions d'une carte aux décalages donnés (en secondes) ; tx_id = carte + rang."""
    return [(f"{carte}-{i}", carte, debut + timedelta(seconds=d)) for i, d in enumerate(decalages_s)]


class TestRegleRafale(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[1]").appName("test-rafale")
                     .config("spark.sql.session.timeZone", "UTC").getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def alertes(self, lignes):
        tx = self.spark.createDataFrame(lignes, "tx_id string, carte_id string, event_time timestamp")
        return alertes_rafale(rafales(tx)).collect()

    def test_sept_transactions_en_30_secondes(self):
        # une alerte à la 6e transaction, une à la 7e ; jamais de doublon malgré les fenêtres qui se chevauchent
        a = self.alertes(serie("A", [0, 5, 10, 15, 20, 25, 30]))
        self.assertEqual(sorted(x.tx_id for x in a), ["A-5", "A-6"])

    def test_cinq_transactions_pas_d_alerte(self):
        self.assertEqual(self.alertes(serie("A", [0, 10, 20, 30, 40])), [])

    def test_six_transactions_alerte(self):
        self.assertEqual([x.tx_id for x in self.alertes(serie("A", [0, 10, 20, 30, 40, 50]))], ["A-5"])

    def test_rafale_a_cheval_sur_deux_minutes(self):
        # 3 transactions à 14:03:50, 3 à 14:04:10 : deux fenêtres fixes de 1 min en verraient 3 + 3
        lignes = serie("A", [0, 1, 2]) + [(f"A-b{i}", "A", T0 + timedelta(seconds=20 + i)) for i in range(3)]
        self.assertEqual(len(self.alertes(lignes)), 1)

    def test_etalees_sur_plus_d_une_minute(self):
        self.assertEqual(self.alertes(serie("A", [0, 14, 28, 42, 56, 70])), [])

    def test_cartes_distinctes_non_melangees(self):
        self.assertEqual(self.alertes(serie("A", [0, 1, 2]) + serie("B", [3, 4, 5])), [])

    def test_format_alerte(self):
        a = self.alertes(serie("A", [0, 1, 2, 3, 4, 5]))[0]
        self.assertEqual(a.asDict().keys(), {"tx_id", "regle", "score", "timestamp_alerte"})
        self.assertEqual((a.regle, a.score), ("rafale", 1.0))
        self.assertRegex(a.timestamp_alerte, r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z$")


if __name__ == "__main__":
    unittest.main()
