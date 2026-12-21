"""Cas limites de la règle « montant anormal » (T21).

  docker compose exec spark spark-submit /opt/paytanja/streaming/tests/test_regle_montant.py
"""
import sys
import unittest
from pathlib import Path

try:
    from pyspark.sql import SparkSession
except ImportError:
    raise unittest.SkipTest("PySpark absent : lancer ce test dans le conteneur spark")

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "spark"))
import os  # noqa: E402

from regle_montant import SCHEMA_GOLD, alertes_montant, decrire_gold  # noqa: E402


class TestRegleMontant(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.master("local[1]").appName("test-montant").getOrCreate()
        cls.gold = cls.spark.createDataFrame([("c42", 300.0, 5, None)], SCHEMA_GOLD)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def alertes(self, lignes, gold):
        tx = self.spark.createDataFrame(lignes, "tx_id string, carte_id string, montant double")
        return alertes_montant(tx, gold).collect()

    def test_seuil_strict(self):
        lignes = [("a", "c42", 4500.0), ("b", "c42", 2900.0),
                  ("c", "c42", 3000.0), ("d", "c42", 3000.01)]
        self.assertEqual(sorted(a.tx_id for a in self.alertes(lignes, self.gold)), ["a", "d"])

    def test_format_alerte(self):
        a = self.alertes([("a", "c42", 4500.0)], self.gold)[0]
        self.assertEqual(a.asDict().keys(), {"tx_id", "regle", "score", "timestamp_alerte"})
        self.assertEqual((a.regle, a.score), ("montant_anormal", 1.0))
        self.assertRegex(a.timestamp_alerte, r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z$")

    def test_aucune_alerte_sans_moyenne(self):
        lignes = [("a", "inconnue", 1e6), ("b", "c42", None)]
        self.assertEqual(self.alertes(lignes, self.gold), [])

    def test_gold_vide_ou_absent(self):
        vide = self.spark.createDataFrame([], SCHEMA_GOLD)
        for gold in (vide, None):
            self.assertEqual(self.alertes([("a", "c42", 1e6)], gold), [])


    def test_source_affichee(self):
        os.environ.pop("GOLD_CSV", None)
        self.assertIn("Gold utilisé : table lakehouse.gold.moyenne_carte, 1 cartes", decrire_gold(self.gold))
        self.assertIn("ATTENTION : table", decrire_gold(None))
        os.environ["GOLD_CSV"] = "/x/faux.csv"
        try:
            self.assertIn("ATTENTION : faux Gold utilisé (GOLD_CSV=/x/faux.csv)", decrire_gold(self.gold))
        finally:
            del os.environ["GOLD_CSV"]

if __name__ == "__main__":
    unittest.main()
