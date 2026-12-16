"""Cas limites de la règle « commerçant à risque » (T24).

  docker compose exec spark spark-submit /opt/paytanja/streaming/tests/test_regle_commercant.py
"""
import sys
import unittest
from pathlib import Path

try:
    from pyspark.sql import SparkSession
except ImportError:
    raise unittest.SkipTest("PySpark absent : lancer ce test dans le conteneur spark")

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "spark"))
from regle_commercant import alertes_commercant, lire_surveilles  # noqa: E402
from regle_montant import alertes_montant  # noqa: E402


class TestRegleCommercant(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.master("local[1]").appName("test-commercant").getOrCreate()
        cls.tx = cls.spark.createDataFrame(
            [("a", "M-077", "c1", 50.0), ("b", "M-001", "c1", 50.0), ("c", "M-013", "c2", 50.0)],
            "tx_id string, commercant_id string, carte_id string, montant double")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def surveilles(self, ids):
        return self.spark.createDataFrame([(i,) for i in ids], "commercant_id string")

    def test_surveille_alerte_les_autres_non(self):
        a = alertes_commercant(self.tx, self.surveilles(["M-013", "M-077"])).collect()
        self.assertEqual(sorted(x.tx_id for x in a), ["a", "c"])      # M-001 : aucune alerte

    def test_format_alerte(self):
        a = alertes_commercant(self.tx, self.surveilles(["M-077"])).collect()[0]
        self.assertEqual(a.asDict().keys(), {"tx_id", "regle", "score", "timestamp_alerte"})
        self.assertEqual((a.regle, a.score), ("commercant_risque", 1.0))
        self.assertRegex(a.timestamp_alerte, r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z$")

    def test_liste_vide(self):
        self.assertEqual(alertes_commercant(self.tx, self.surveilles([])).collect(), [])

    def test_union_avec_la_regle_montant(self):
        gold = self.spark.createDataFrame([("c1", 1.0, 5, None)],
                                          "carte_id string, moyenne_montant double, nb_transactions bigint, date_calcul date")
        union = alertes_montant(self.tx, gold).unionByName(alertes_commercant(self.tx, self.surveilles(["M-077"])))
        self.assertEqual(sorted((x.tx_id, x.regle) for x in union.collect()),
                         [("a", "commercant_risque"), ("a", "montant_anormal"), ("b", "montant_anormal")])

    def test_lecture_csv_sans_doublon_ni_espace(self):
        import os, tempfile
        with tempfile.NamedTemporaryFile("w", suffix=".csv", delete=False) as f:
            f.write("commercant_id\nM-077\n M-077\nM-013\n")
        os.environ["COMMERCANTS_SURVEILLES"] = f.name
        try:
            self.assertEqual(sorted(r.commercant_id for r in lire_surveilles(self.spark).collect()), ["M-013", "M-077"])
            self.assertEqual(len(alertes_commercant(self.tx, lire_surveilles(self.spark)).collect()), 2)
        finally:
            del os.environ["COMMERCANTS_SURVEILLES"]

    def test_liste_du_depot(self):
        ids = {r.commercant_id for r in lire_surveilles(self.spark).collect()}
        self.assertIn("M-077", ids)
        self.assertNotIn("M-001", ids)


if __name__ == "__main__":
    unittest.main()
