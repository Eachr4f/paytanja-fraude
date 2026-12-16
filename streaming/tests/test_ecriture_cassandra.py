"""Écriture Cassandra (T30).

Sans Cassandra (préparation des lignes) et avec Cassandra (requête des 20 dernières transactions) :
  docker compose exec spark spark-submit /opt/paytanja/streaming/tests/test_ecriture_cassandra.py
Prérequis du second groupe : bash streaming/cassandra/creer_schema.sh
"""
import os
import sys
import unittest
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

try:
    from pyspark.sql import SparkSession
except ImportError:
    raise unittest.SkipTest("PySpark absent : lancer ce test dans le conteneur spark")

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "spark"))
from ecriture_cassandra import KEYSPACE, TABLE, ecrire, preparer, selection  # noqa: E402

T0 = datetime(2026, 12, 15, 14, 0, 0, tzinfo=timezone.utc)
T0_MS = int(T0.timestamp() * 1000)


class TestPreparation(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[1]").appName("test-cassandra")
                     .config("spark.sql.session.timeZone", "UTC").getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def lignes(self, donnees):
        tx = self.spark.createDataFrame(
            donnees, "tx_id string, carte_id string, montant double, ville string, commercant_id string, event_time timestamp")
        return selection(tx).collect()

    def test_colonnes_montant_decimal_et_date_en_millisecondes(self):
        (ligne,) = self.lignes([("T-1", "c1", 363.6949, "Fes", "M-001", T0)])
        self.assertEqual(ligne.asDict(), {"carte_id": "c1", "ts": T0_MS, "tx_id": "T-1",
                                          "montant": Decimal("363.69"), "ville": "Fes", "commercant_id": "M-001"})

    def test_cles_nulles_rejetees_et_comptees(self):
        lignes = self.lignes([("T-1", "c1", 10.0, "Fes", "M-001", T0),
                              ("T-2", None, 10.0, "Fes", "M-001", T0),        # carte_id nul
                              (None, "c1", 10.0, "Fes", "M-001", T0),         # tx_id nul
                              ("T-4", "c1", 10.0, "Fes", "M-001", None)])     # ts nul (date illisible)
        valides, rejetees = preparer(lignes)
        self.assertEqual([v[2] for v in valides], ["T-1"])
        self.assertEqual(rejetees, 3)

    def test_montant_ou_ville_nuls_acceptes(self):
        valides, rejetees = preparer(self.lignes([("T-1", "c1", None, None, None, T0)]))
        self.assertEqual((len(valides), rejetees), (1, 0))

    def test_lot_vide(self):
        self.assertEqual(preparer([]), ([], 0))


def cassandra_joignable():
    try:
        from cassandra.cluster import Cluster
        cluster = Cluster([os.environ.get("CASSANDRA_HOST", "cassandra-1")],
                          port=int(os.environ.get("CASSANDRA_PORT", "9042")), connect_timeout=5)
        return cluster.connect()
    except Exception:
        return None


@unittest.skipIf(cassandra_joignable() is None, "Cassandra injoignable (pilote absent ou service arrêté)")
class TestRequete20Dernieres(unittest.TestCase):
    """Validation du cahier A6 : 50 transactions pour une carte, la requête renvoie les 20 plus récentes."""

    @classmethod
    def setUpClass(cls):
        cls.s = cassandra_joignable()
        cls.carte = "test-t30-" + uuid.uuid4().hex[:8]

    def tearDown(self):
        self.s.execute(f"DELETE FROM {KEYSPACE}.{TABLE} WHERE carte_id = %s", (self.carte,))

    def charger(self, n=50):
        lignes = [(self.carte, T0 + timedelta(seconds=i), f"T-{i:03d}", Decimal("10.00") + i, "Fes", "M-001")
                  for i in range(n)]
        ecrire(lignes, self.s)
        return lignes

    def lire(self):
        return list(self.s.execute(f"SELECT * FROM {KEYSPACE}.{TABLE} WHERE carte_id = %s LIMIT 20", (self.carte,)))

    def test_vingt_plus_recentes_de_la_plus_recente_a_la_plus_ancienne(self):
        self.charger(50)
        rows = self.lire()
        self.assertEqual([r.tx_id for r in rows], [f"T-{i:03d}" for i in range(49, 29, -1)])
        self.assertTrue(all(rows[i].ts > rows[i + 1].ts for i in range(19)))
        self.assertEqual(rows[0].montant, Decimal("59.00"))

    def test_rejeu_sans_doublon(self):
        self.charger(50)
        self.charger(50)                                   # micro-batch rejoué après redémarrage
        n = self.s.execute(f"SELECT COUNT(*) FROM {KEYSPACE}.{TABLE} WHERE carte_id = %s", (self.carte,)).one()[0]
        self.assertEqual(n, 50)

    def test_meme_milliseconde_deux_transactions(self):
        ecrire([(self.carte, T0, "T-a", Decimal("1.00"), "Fes", "M-001"),
                (self.carte, T0, "T-b", Decimal("2.00"), "Fes", "M-001")], self.s)
        self.assertEqual([r.tx_id for r in self.lire()], ["T-a", "T-b"])   # tx_id ASC à ts égal


if __name__ == "__main__":
    unittest.main()
