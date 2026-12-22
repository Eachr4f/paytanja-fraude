"""Évaluation (T34) : VP, FP, FN, division par zéro, rafale par incident, période, relance.

  docker compose exec spark spark-submit /opt/paytanja/batch/tests/test_evaluation.py
Utilise un entrepôt temporaire : les vraies tables ne sont jamais touchées.
"""
import sys
import tempfile
import unittest
from datetime import date, datetime, timedelta
from pathlib import Path

try:
    from pyspark.sql import SparkSession
except ImportError:
    raise unittest.SkipTest("PySpark absent : lancer ce test dans le conteneur spark")

BATCH = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(BATCH / "iceberg"), str(BATCH / "evaluation")]
from creer_tables import creer_tables  # noqa: E402
from evaluation import ALERTES, BRONZE, EVALUATION, SILVER, ecrire, evaluer, verifier_silver  # noqa: E402

J = date(2026, 12, 22)
DEBUT, FIN = datetime(2026, 12, 22, 16, 0), datetime(2026, 12, 22, 17, 0)
A, B = "a" * 16, "b" * 16
n = iter(range(1, 10**6))


def tx(moment=DEBUT + timedelta(minutes=10), fraude="aucune", carte=A):
    return {"tx_id": f"T-{next(n):012x}", "carte_id": carte, "montant": 100.0, "ville": "Tanger",
            "commercant_id": "M-013", "timestamp": moment, "fraude_injectee": fraude,
            "ingested_at": moment + timedelta(seconds=1), "jour": moment.date()}


def rafale(debut, carte=A):
    """7 transactions à 5 s d'intervalle, toutes marquées `rafale` (comme le générateur)."""
    return [tx(debut + timedelta(seconds=5 * k), "rafale", carte) for k in range(7)]


class TestEvaluation(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dossier = tempfile.TemporaryDirectory()
        cls.spark = (SparkSession.builder.master("local[2]").appName("test-evaluation")
                     .config("spark.sql.catalog.lakehouse.warehouse", f"file://{cls.dossier.name}")
                     .getOrCreate())
        cls.spark.sparkContext.setLogLevel("OFF")
        creer_tables(cls.spark)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.dossier.cleanup()

    def setUp(self):
        for table in (SILVER, BRONZE, ALERTES, EVALUATION):
            self.spark.sql(f"DELETE FROM {table}")

    def ecrire_table(self, table, lignes):
        schema = self.spark.table(table).schema
        self.spark.createDataFrame([[l.get(c.name) for c in schema] for l in lignes], schema) \
            .writeTo(table).append()

    def silver(self, *lignes):
        self.ecrire_table(SILVER, lignes)

    def alerte(self, t, regle):
        self.ecrire_table(ALERTES, [{"tx_id": t["tx_id"], "regle": regle, "score": 1.0,
                                     "timestamp_alerte": t["ingested_at"], "ingested_at": t["ingested_at"]}])

    def resultat(self, debut=DEBUT, fin=FIN):
        return {l.regle: l for l in evaluer(self.spark, debut, fin).collect()}

    def test_vp_fp_fn(self):
        """3 fraudes montant, 2 détectées ; 1 alerte sur un paiement honnête."""
        f1, f2, f3, honnete = (tx(fraude="montant_anormal"), tx(fraude="montant_anormal"),
                               tx(fraude="montant_anormal"), tx())
        self.silver(f1, f2, f3, honnete, tx())
        self.alerte(f1, "montant_anormal"); self.alerte(f2, "montant_anormal"); self.alerte(honnete, "montant_anormal")
        r = self.resultat()["montant_anormal"]
        self.assertEqual((r.nb_alertes, r.vrais_positifs, r.faux_positifs, r.faux_negatifs), (3, 2, 1, 1))
        self.assertAlmostEqual(r.precision, 2 / 3)
        self.assertAlmostEqual(r.rappel, 2 / 3)
        self.assertIsNone(r.nb_incidents)          # niveau incident : rafale seulement

    def test_division_par_zero(self):
        """Ni alerte ni fraude : précision et rappel valent null, sans erreur."""
        self.silver(tx(), tx())
        r = self.resultat()["voyage_impossible"]
        self.assertEqual((r.nb_alertes, r.vrais_positifs, r.faux_positifs, r.faux_negatifs), (0, 0, 0, 0))
        self.assertIsNone(r.precision)
        self.assertIsNone(r.rappel)
        self.assertIsNone(r.precision_large)

    def test_rafale_par_transaction_et_par_incident(self):
        """2 rafales ; la première alerte sur sa 6e et sa 7e transaction, la seconde n'est pas vue."""
        r1, r2 = rafale(DEBUT + timedelta(minutes=5)), rafale(DEBUT + timedelta(minutes=20))
        self.silver(*r1, *r2)
        self.alerte(r1[5], "rafale"); self.alerte(r1[6], "rafale")
        r = self.resultat()["rafale"]
        self.assertEqual((r.vrais_positifs, r.faux_positifs, r.faux_negatifs), (2, 0, 12))
        self.assertAlmostEqual(r.rappel, 2 / 14)           # bas par construction
        self.assertEqual((r.nb_incidents, r.incidents_detectes), (2, 1))
        self.assertAlmostEqual(r.rappel_incident, 0.5)

    def test_incidents_par_carte(self):
        """Deux rafales en même temps sur deux cartes : deux incidents, pas un."""
        self.silver(*rafale(DEBUT + timedelta(minutes=5), A), *rafale(DEBUT + timedelta(minutes=5), B))
        self.assertEqual(self.resultat()["rafale"].nb_incidents, 2)

    def test_hors_periode_ignore(self):
        """Fraudes et alertes hors période : ni comptées, ni manquées."""
        avant, apres = tx(DEBUT - timedelta(minutes=1), "montant_anormal"), tx(FIN + timedelta(seconds=1), "montant_anormal")
        dedans = tx(fraude="montant_anormal")
        self.silver(avant, apres, dedans)
        self.alerte(avant, "montant_anormal"); self.alerte(dedans, "montant_anormal")
        r = self.resultat()["montant_anormal"]
        self.assertEqual((r.nb_alertes, r.vrais_positifs, r.faux_negatifs), (1, 1, 0))

    def test_rafale_commencee_avant_la_periode(self):
        """Une rafale à cheval sur le début n'est pas un incident de la période."""
        self.silver(*rafale(DEBUT - timedelta(seconds=10)))
        self.assertEqual(self.resultat()["rafale"].nb_incidents, 0)

    def test_precision_large(self):
        """Alerte commerçant sur une transaction de rafale : fausse au sens strict, juste au sens large."""
        t, honnete = tx(fraude="rafale"), tx()
        self.silver(t, honnete)
        self.alerte(t, "commercant_risque"); self.alerte(honnete, "commercant_risque")
        r = self.resultat()["commercant_risque"]
        self.assertEqual((r.vrais_positifs, r.faux_positifs), (0, 2))
        self.assertAlmostEqual(r.precision, 0.0)
        self.assertAlmostEqual(r.precision_large, 0.5)

    def test_alerte_en_double_comptee_une_fois(self):
        t = tx(fraude="montant_anormal")
        self.silver(t)
        self.alerte(t, "montant_anormal"); self.alerte(t, "montant_anormal")
        r = self.resultat()["montant_anormal"]
        self.assertEqual((r.nb_alertes, r.vrais_positifs), (1, 1))

    def test_relance_identique_et_autres_periodes_gardees(self):
        t = tx(fraude="montant_anormal")
        self.silver(t, tx(DEBUT + timedelta(hours=2)))
        self.alerte(t, "montant_anormal")
        autre_debut, autre_fin = DEBUT + timedelta(hours=1, minutes=30), FIN + timedelta(hours=2)
        ecrire(self.spark, evaluer(self.spark, autre_debut, autre_fin), autre_debut, autre_fin)
        lire = lambda: sorted(tuple(l)[:-1] for l in self.spark.table(EVALUATION).collect())   # sans calcule_le
        ecrire(self.spark, evaluer(self.spark, DEBUT, FIN), DEBUT, FIN)
        avant = lire()
        ecrire(self.spark, evaluer(self.spark, DEBUT, FIN), DEBUT, FIN)
        self.assertEqual(lire(), avant)
        self.assertEqual(len(avant), 8)                    # 4 règles x 2 périodes

    def test_silver_vide_refuse(self):
        with self.assertRaisesRegex(ValueError, "Aucune transaction dans Silver"):
            verifier_silver(self.spark, DEBUT, FIN)

    def test_fraude_injectee_seule_reference(self):
        """Sans alerte, toutes les fraudes sont des faux négatifs ; aucun faux positif."""
        self.silver(tx(fraude="commercant_risque"), tx(fraude="montant_anormal"), tx())
        r = self.resultat()
        self.assertEqual((r["commercant_risque"].faux_negatifs, r["montant_anormal"].faux_negatifs), (1, 1))
        self.assertEqual(sum(l.faux_positifs for l in r.values()), 0)


if __name__ == "__main__":
    unittest.main(warnings="ignore")
