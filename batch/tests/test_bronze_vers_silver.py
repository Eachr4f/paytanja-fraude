"""Bronze -> Silver (T26) : règles de rejet, retardataires, doublons, idempotence.

  docker compose exec spark spark-submit /opt/paytanja/batch/tests/test_bronze_vers_silver.py
Utilise un entrepôt temporaire : les vraies tables ne sont jamais touchées.
"""
import sys
import tempfile
import unittest
from datetime import date, datetime
from pathlib import Path

try:
    from pyspark.sql import SparkSession
except ImportError:
    raise unittest.SkipTest("PySpark absent : lancer ce test dans le conteneur spark")

BATCH = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(BATCH / "iceberg"), str(BATCH / "jobs")]
from bronze_vers_silver import BRONZE, REJETS, SILVER, executer  # noqa: E402
from creer_tables import creer_tables  # noqa: E402

J = date(2026, 12, 19)
CARTE = "a91f03c7e2b4d815"


def ligne(n, ts="2026-12-19T10:00:00.000Z", arrivee="2026-12-19 10:00:01", **champs):
    """Une ligne de Bronze valide, modifiable par champs."""
    base = {"tx_id": f"T-{n:012x}", "carte_id": CARTE, "montant": 450.0, "ville": "Tanger",
            "commercant_id": "M-013", "timestamp": ts, "fraude_injectee": "aucune",
            "ingested_at": datetime.fromisoformat(arrivee)}
    return {**base, **champs}


class TestBronzeVersSilver(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dossier = tempfile.TemporaryDirectory()
        cls.spark = (SparkSession.builder.master("local[2]").appName("test-silver")
                     .config("spark.sql.catalog.lakehouse.warehouse", f"file://{cls.dossier.name}")
                     .getOrCreate())
        cls.spark.sparkContext.setLogLevel("OFF")
        creer_tables(cls.spark)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.dossier.cleanup()

    def setUp(self):
        for table in (BRONZE, SILVER, REJETS):
            self.spark.sql(f"DELETE FROM {table}")

    def bronze(self, *lignes):
        schema = self.spark.table(BRONZE).schema
        self.spark.createDataFrame([[l[c.name] for c in schema] for l in lignes], schema) \
            .writeTo(BRONZE).append()

    def silver(self):
        return {l.tx_id: l for l in self.spark.table(SILVER).collect()}

    def rejets(self):
        return {l.tx_id: l.raison for l in self.spark.table(REJETS).collect()}

    def test_ligne_valide_typee(self):
        self.bronze(ligne(1, fraude_injectee="rafale"))
        executer(self.spark, J)
        l = self.silver()["T-000000000001"]
        self.assertEqual((l.timestamp, l.jour, l.fraude_injectee),
                         (datetime(2026, 12, 19, 10, 0), J, "rafale"))
        self.assertEqual(self.rejets(), {})

    def test_regles_de_rejet(self):
        self.bronze(ligne(1, montant=-5.0), ligne(2, montant=None), ligne(3, ville="Paris"),
                    ligne(4, commercant_id="M-101"), ligne(5, carte_id="C-0042"),
                    ligne(6, fraude_injectee="oui"), ligne(7, tx_id="T-1"),
                    ligne(8, montant=0.0, ville=None))
        executer(self.spark, J)
        self.assertEqual(self.silver(), {})
        r = self.rejets()
        self.assertEqual(r["T-000000000001"], "montant invalide")
        self.assertEqual(r["T-000000000003"], "ville inconnue")
        self.assertEqual(r["T-000000000004"], "commercant_id invalide")
        self.assertEqual(r["T-000000000005"], "carte_id invalide")
        self.assertEqual(r["T-000000000006"], "fraude_injectee invalide")
        self.assertEqual(r["T-1"], "tx_id invalide")
        self.assertEqual(r["T-000000000008"], "montant invalide, ville inconnue")

    def test_retardataire_de_minuit(self):
        """Payé le 19 à 23:59:59, arrivé le 20 : il appartient au 19."""
        self.bronze(ligne(1, ts="2026-12-19T23:59:59.900Z", arrivee="2026-12-20 00:00:05"),
                    ligne(2, ts="2026-12-20T00:00:01.000Z", arrivee="2026-12-20 00:00:02"))
        executer(self.spark, J)
        self.assertEqual(set(self.silver()), {"T-000000000001"})

    def test_date_illisible_ou_future(self):
        """Sans date fiable, la ligne est rattachée au jour de son arrivée et rejetée."""
        self.bronze(ligne(1, ts="hier"), ligne(2, ts="2099-01-01T00:00:00.000Z"))
        executer(self.spark, J)
        self.assertEqual(self.rejets(), {"T-000000000001": "date illisible",
                                         "T-000000000002": "date dans le futur"})

    def test_doublon_premiere_arrivee_gardee(self):
        self.bronze(ligne(1, montant=100.0, arrivee="2026-12-19 10:00:01"),
                    ligne(1, montant=999.0, arrivee="2026-12-19 10:05:00"))
        executer(self.spark, J)
        self.assertEqual(self.silver()["T-000000000001"].montant, 100.0)
        self.assertEqual(self.rejets(), {"T-000000000001": "doublon"})

    def test_relance_identique_et_autres_jours_intacts(self):
        self.bronze(ligne(1), ligne(2, montant=-1.0),
                    ligne(3, ts="2026-12-18T09:00:00.000Z", arrivee="2026-12-18 09:00:01"))
        executer(self.spark, date(2026, 12, 18))
        premier = executer(self.spark, J)
        second = executer(self.spark, J)
        self.assertEqual(premier, second)
        self.assertEqual(self.spark.table(SILVER).count(), 2)       # T-1 (19) et T-3 (18)
        self.assertEqual(self.spark.table(REJETS).count(), 1)

    def test_jour_vide_remplace(self):
        """Si Bronze n'a plus rien pour le jour, la relance vide aussi Silver pour ce jour."""
        self.bronze(ligne(1))
        executer(self.spark, J)
        self.spark.sql(f"DELETE FROM {BRONZE}")
        executer(self.spark, J)
        self.assertEqual(self.silver(), {})


if __name__ == "__main__":
    unittest.main(warnings="ignore")
