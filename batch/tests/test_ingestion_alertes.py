"""Ingestion Bronze des alertes (T25) : alerte répétée, plusieurs règles, date illisible.

  docker compose exec spark spark-submit /opt/paytanja/batch/tests/test_ingestion_alertes.py
Utilise un entrepôt temporaire : les vraies tables ne sont jamais touchées.
"""
import json
import sys
import tempfile
import unittest
from datetime import datetime
from pathlib import Path

try:
    from pyspark.sql import SparkSession
except ImportError:
    raise unittest.SkipTest("PySpark absent : lancer ce test dans le conteneur spark")

BATCH = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(BATCH / "iceberg"), str(BATCH / "ingestion_bronze")]
from creer_tables import creer_tables  # noqa: E402
from ingestion_alertes import TABLE, decoder, traiter  # noqa: E402


def alerte(tx_id, regle="montant_anormal", **champs):
    return json.dumps({"tx_id": tx_id, "regle": regle, "score": 1.0,
                       "timestamp_alerte": "2026-12-16T10:15:32.480Z", **champs})


class TestIngestionAlertes(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dossier = tempfile.TemporaryDirectory()
        cls.spark = (SparkSession.builder.master("local[2]").appName("test-alertes")
                     .config("spark.sql.catalog.lakehouse.warehouse", f"file://{cls.dossier.name}")
                     .getOrCreate())
        cls.spark.sparkContext.setLogLevel("OFF")
        creer_tables(cls.spark)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.dossier.cleanup()

    def setUp(self):
        self.spark.sql(f"DELETE FROM {TABLE}")

    def ingerer(self, *messages):
        traiter(decoder(self.spark.createDataFrame([(m,) for m in messages], "value string")), 0)

    def cles(self):
        return sorted((l.tx_id, l.regle) for l in self.spark.table(TABLE).collect())

    def test_alerte_reemise(self):
        """Au moins une fois : la même alerte, dans le même lot puis dans un lot rejoué."""
        self.ingerer(alerte("T-1"), alerte("T-1"))
        self.ingerer(alerte("T-1", timestamp_alerte="2026-12-16T10:20:00.000Z"))
        self.assertEqual(self.cles(), [("T-1", "montant_anormal")])

    def test_deux_regles_meme_paiement(self):
        self.ingerer(alerte("T-1"), alerte("T-1", "commercant_risque"), alerte("T-2", "rafale"))
        self.assertEqual(self.cles(), [("T-1", "commercant_risque"), ("T-1", "montant_anormal"),
                                       ("T-2", "rafale")])

    def test_date_convertie(self):
        self.ingerer(alerte("T-1"))
        ligne = self.spark.table(TABLE).first()
        self.assertEqual(ligne.timestamp_alerte, datetime(2026, 12, 16, 10, 15, 32, 480000))
        self.assertEqual(ligne.score, 1.0)
        self.assertIsNotNone(ligne.ingested_at)

    def test_date_illisible_gardee(self):
        self.ingerer(alerte("T-1", timestamp_alerte="hier"))
        self.assertIsNone(self.spark.table(TABLE).first().timestamp_alerte)

    def test_sans_cle_ecartee(self):
        self.ingerer("pas du json", json.dumps({"tx_id": "T-9", "score": 1.0}),
                     json.dumps({"regle": "rafale"}), alerte("T-1"))
        self.assertEqual(self.cles(), [("T-1", "montant_anormal")])


if __name__ == "__main__":
    unittest.main(warnings="ignore")
