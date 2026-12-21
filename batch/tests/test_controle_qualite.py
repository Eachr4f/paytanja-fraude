"""Contrôle qualité (T27) : un jour propre passe ; chaque défaut le fait échouer.

  docker compose exec spark spark-submit /opt/paytanja/batch/tests/test_controle_qualite.py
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
from controle_qualite import REJETS, SILVER, controler, mesurer  # noqa: E402
from creer_tables import creer_tables  # noqa: E402

J = date(2026, 12, 19)


def ligne(n, **champs):
    base = {"tx_id": f"T-{n:012x}", "carte_id": "a91f03c7e2b4d815", "montant": 450.0, "ville": "Tanger",
            "commercant_id": "M-013", "timestamp": datetime(2026, 12, 19, 10, 0), "fraude_injectee": "aucune",
            "ingested_at": datetime(2026, 12, 19, 10, 0, 1), "jour": J}
    return {**base, **champs}


class TestControleQualite(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dossier = tempfile.TemporaryDirectory()
        cls.spark = (SparkSession.builder.master("local[2]").appName("test-qualite")
                     .config("spark.sql.catalog.lakehouse.warehouse", f"file://{cls.dossier.name}")
                     .getOrCreate())
        cls.spark.sparkContext.setLogLevel("OFF")
        creer_tables(cls.spark)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.dossier.cleanup()

    def setUp(self):
        for table in (SILVER, REJETS):
            self.spark.sql(f"DELETE FROM {table}")

    def ecrire(self, table, lignes):
        schema = self.spark.table(table).schema
        self.spark.createDataFrame([[l.get(c.name) for c in schema] for l in lignes], schema) \
            .writeTo(table).append()

    def echecs(self, silver, nb_rejets=0):
        """Écrit Silver (et des rejets), lance le contrôle, retourne les contrôles échoués."""
        self.ecrire(SILVER, silver)
        if nb_rejets:
            self.ecrire(REJETS, [{**ligne(1000 + i), "timestamp": "x", "raison": "montant invalide"}
                                 for i in range(nb_rejets)])
        return [nom for nom, _, _, ok in controler(mesurer(self.spark, J)) if not ok]

    def propres(self, n=20):
        return [ligne(i) for i in range(n)]

    def test_jour_propre(self):
        self.assertEqual(self.echecs(self.propres(), nb_rejets=1), [])   # 1 rejet sur 21 = 4,8 %

    def test_jour_vide(self):
        self.assertEqual(self.echecs([]), ["Silver du jour non vide"])

    def test_doublon(self):
        self.assertEqual(self.echecs(self.propres() + [ligne(0)]), ["tx_id en double"])

    def test_champ_nul(self):
        self.assertEqual(self.echecs(self.propres() + [ligne(99, carte_id=None)]),
                         ["Lignes avec un champ obligatoire nul"])

    def test_montant_negatif(self):
        """Démonstration demandée : un montant négatif arrivé jusqu'à Silver bloque le DAG."""
        self.assertEqual(self.echecs(self.propres() + [ligne(99, montant=-5.0)]), ["Montants <= 0"])

    def test_ville_inconnue(self):
        self.assertEqual(self.echecs(self.propres() + [ligne(99, ville="Paris")]), ["Villes inconnues"])

    def test_date_hors_du_jour(self):
        self.assertEqual(self.echecs(self.propres() + [ligne(99, timestamp=datetime(2026, 12, 18, 23, 0))]),
                         ["Dates hors du jour traité"])

    def test_fraude_hors_contrat(self):
        self.assertEqual(self.echecs(self.propres() + [ligne(99, fraude_injectee="oui")]),
                         ["fraude_injectee hors contrat"])

    def test_trop_de_rejets(self):
        self.assertEqual(self.echecs(self.propres(), nb_rejets=2), ["Taux de rejet"])   # 2 sur 22 = 9,1 %

    def test_autre_jour_ignore(self):
        self.assertEqual(self.echecs(self.propres() + [ligne(99, montant=-5.0, jour=date(2026, 12, 18),
                                                             timestamp=datetime(2026, 12, 18, 9, 0))]), [])


if __name__ == "__main__":
    unittest.main(warnings="ignore")
