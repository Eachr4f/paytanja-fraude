"""Tables Iceberg (T13) : colonnes, partitions, relance sans perte, MERGE sans doublon.

  docker compose exec spark spark-submit /opt/paytanja/batch/tests/test_tables.py
Utilise un entrepôt temporaire : les vraies tables ne sont jamais touchées.
"""
import re
import sys
import tempfile
import unittest
from pathlib import Path

try:
    from pyspark.sql import SparkSession
except ImportError:
    raise unittest.SkipTest("PySpark absent : lancer ce test dans le conteneur spark")

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "iceberg"))
from creer_tables import TABLES, creer_tables  # noqa: E402

# Recopié des contrats (contrats/*.md) et non de tables.sql : le test détecte un écart.
TRANSACTION = [("tx_id", "string"), ("carte_id", "string"), ("montant", "double"), ("ville", "string"),
               ("commercant_id", "string"), ("timestamp", "string"), ("fraude_injectee", "string")]
ALERTE = [("tx_id", "string"), ("regle", "string"), ("score", "double"), ("timestamp_alerte", "timestamp")]
MOYENNE = [("carte_id", "string"), ("moyenne_montant", "double"), ("nb_transactions", "bigint"),
           ("date_calcul", "date")]
PARTITIONS = {"bronze.transactions": "days(ingested_at)", "bronze.alertes": "days(ingested_at)",
              "silver.transactions": "jour", "silver.rejets": "jour",
              "gold.kpi_jour_ville": "jour", "gold.moyenne_carte": None, "gold.evaluation": None}


class TestTables(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dossier = tempfile.TemporaryDirectory()
        cls.spark = (SparkSession.builder.master("local[2]").appName("test-tables")
                     .config("spark.sql.catalog.lakehouse.warehouse", f"file://{cls.dossier.name}")
                     .getOrCreate())
        cls.spark.sparkContext.setLogLevel("OFF")
        creer_tables(cls.spark)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.dossier.cleanup()

    def colonnes(self, nom):
        return self.spark.table(f"lakehouse.{nom}").dtypes

    def test_tables_vides(self):
        trouvees = {f"{e}.{t.tableName}" for e in ("bronze", "silver", "gold")
                    for t in self.spark.sql(f"SHOW TABLES IN lakehouse.{e}").collect()}
        self.assertEqual(trouvees, set(TABLES))
        for nom in TABLES:
            self.assertEqual(self.spark.table(f"lakehouse.{nom}").count(), 0, nom)

    def test_colonnes_des_contrats(self):
        arrivee = [("ingested_at", "timestamp")]
        self.assertEqual(self.colonnes("bronze.transactions"), TRANSACTION + arrivee)
        self.assertEqual(self.colonnes("bronze.alertes"), ALERTE + arrivee)
        self.assertEqual(self.colonnes("gold.moyenne_carte"), MOYENNE)

    def test_silver_type_la_date(self):
        self.assertEqual(dict(self.colonnes("silver.transactions"))["timestamp"], "timestamp")
        self.assertEqual(dict(self.colonnes("silver.rejets"))["timestamp"], "string")

    def test_partitions(self):
        for nom, attendu in PARTITIONS.items():
            ddl = self.spark.sql(f"SHOW CREATE TABLE lakehouse.{nom}").first()[0]
            trouve = re.search(r"PARTITIONED BY \((.+)\)", ddl)
            self.assertEqual(trouve.group(1) if trouve else None, attendu, nom)

    def test_relance_et_merge(self):
        """Relancer la création garde les données. Le même MERGE deux fois n'ajoute rien."""
        for _ in range(2):
            self.spark.sql("""
                MERGE INTO lakehouse.bronze.alertes t
                USING (SELECT 'T-1' tx_id, 'rafale' regle, 1.0D score,
                              current_timestamp() timestamp_alerte, current_timestamp() ingested_at) s
                ON t.tx_id = s.tx_id AND t.regle = s.regle
                WHEN NOT MATCHED THEN INSERT *""")
            creer_tables(self.spark)
        self.assertEqual(self.spark.table("lakehouse.bronze.alertes").count(), 1)
        self.spark.sql("DELETE FROM lakehouse.bronze.alertes")

    def test_gold_refuse_un_nul(self):
        with self.assertRaisesRegex(Exception, "(?i)null"):
            self.spark.sql("""INSERT INTO lakehouse.gold.moyenne_carte
                              SELECT 'c1', CAST(NULL AS double), 1L, DATE '2026-12-16'""")
        self.assertEqual(self.spark.table("lakehouse.gold.moyenne_carte").count(), 0)


if __name__ == "__main__":
    unittest.main(warnings="ignore")
