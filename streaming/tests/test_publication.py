"""Format des messages publiés dans `alertes` (T23).

  docker compose exec spark spark-submit /opt/paytanja/streaming/tests/test_publication.py
"""
import json
import sys
import unittest
from pathlib import Path

try:
    from pyspark.sql import SparkSession
except ImportError:
    raise unittest.SkipTest("PySpark absent : lancer ce test dans le conteneur spark")

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "spark"))
from publication import vers_messages  # noqa: E402


class TestPublication(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.master("local[1]").appName("test-publication").getOrCreate()

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_cle_et_valeur_conformes_au_contrat(self):
        alertes = self.spark.createDataFrame(
            [("T-1", "montant_anormal", 1.0, "2026-12-15T10:15:32.480Z")],
            "tx_id string, regle string, score double, timestamp_alerte string")
        ligne = vers_messages(alertes).collect()[0]
        self.assertEqual(ligne.key, "T-1")                    # clé = tx_id
        self.assertEqual(json.loads(ligne.value), {
            "tx_id": "T-1", "regle": "montant_anormal", "score": 1.0,
            "timestamp_alerte": "2026-12-15T10:15:32.480Z"})   # exactement les 4 champs du contrat

    def test_aucun_champ_en_plus(self):
        # même si le DataFrame d'entrée porte d'autres colonnes (ex. fraude_injectee)
        alertes = self.spark.createDataFrame(
            [("T-2", "rafale", 1.0, "2026-12-15T10:15:32.480Z", "rafale")],
            "tx_id string, regle string, score double, timestamp_alerte string, fraude_injectee string")
        valeur = json.loads(vers_messages(alertes).collect()[0].value)
        self.assertEqual(sorted(valeur), ["regle", "score", "timestamp_alerte", "tx_id"])


if __name__ == "__main__":
    unittest.main()
