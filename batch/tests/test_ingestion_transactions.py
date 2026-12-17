"""Ingestion Bronze des transactions (T14) : rejeu, doublons, messages incomplets.

  docker compose exec spark spark-submit /opt/paytanja/batch/tests/test_ingestion_transactions.py
Utilise un entrepôt temporaire : les vraies tables ne sont jamais touchées.
"""
import json
import sys
import tempfile
import unittest
from pathlib import Path

try:
    from pyspark.sql import SparkSession
except ImportError:
    raise unittest.SkipTest("PySpark absent : lancer ce test dans le conteneur spark")

BATCH = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(BATCH / "iceberg"), str(BATCH / "ingestion_bronze")]
from creer_tables import creer_tables  # noqa: E402
from ingestion_transactions import TABLE, decoder, traiter  # noqa: E402


def tx(tx_id, **champs):
    return json.dumps({"tx_id": tx_id, "carte_id": "a91f03c7e2b4d815", "montant": 450.0, "ville": "Tanger",
                       "commercant_id": "M-013", "timestamp": "2026-12-16T10:15:30.123Z",
                       "fraude_injectee": "aucune", **champs})


class TestIngestionTransactions(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dossier = tempfile.TemporaryDirectory()
        cls.spark = (SparkSession.builder.master("local[2]").appName("test-ingestion")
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

    def lignes(self):
        return {l.tx_id: l for l in self.spark.table(TABLE).collect()}

    def test_lot_rejoue(self):
        for _ in range(2):
            self.ingerer(tx("T-1"), tx("T-2"))
        self.assertEqual(self.spark.table(TABLE).count(), 2)

    def test_lot_partiellement_rejoue(self):
        self.ingerer(tx("T-1"))
        self.ingerer(tx("T-1", montant=999.0), tx("T-2"))
        self.assertEqual(self.spark.table(TABLE).count(), 2)
        self.assertEqual(self.lignes()["T-1"].montant, 450.0)   # la première version est gardée

    def test_doublon_dans_un_lot(self):
        self.ingerer(tx("T-1"), tx("T-1"))
        self.assertEqual(self.spark.table(TABLE).count(), 1)

    def test_contenu_fidele(self):
        self.ingerer(tx("T-1", fraude_injectee="rafale"))
        ligne = self.lignes()["T-1"]
        self.assertEqual(ligne.timestamp, "2026-12-16T10:15:30.123Z")
        self.assertEqual(ligne.fraude_injectee, "rafale")
        self.assertIsNotNone(ligne.ingested_at)

    def test_ligne_invalide_gardee(self):
        """Bronze garde une ligne fausse ou incomplète : c'est Silver qui la rejettera."""
        self.ingerer(tx("T-1", montant=-5.0), tx("T-2", montant="abc"), json.dumps({"tx_id": "T-3"}))
        lignes = self.lignes()
        self.assertEqual((lignes["T-1"].montant, lignes["T-2"].montant, lignes["T-3"].ville), (-5.0, None, None))
        self.assertEqual(lignes["T-2"].ville, "Tanger")

    def test_sans_tx_id_ecartee(self):
        self.ingerer("pas du json", json.dumps({"montant": 1.0}), tx("T-1"))
        self.assertEqual(set(self.lignes()), {"T-1"})


if __name__ == "__main__":
    unittest.main(warnings="ignore")
