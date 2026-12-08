"""Tests de la pseudonymisation (T12)."""
import os
import re
import sys
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "producteur"))
from pseudonymisation import charger_secret, pseudonymiser  # noqa: E402

SECRET = b"secret-de-test"


class TestPseudonymisation(unittest.TestCase):
    def test_valeur_de_reference(self):
        # Valeur calculée indépendamment : détecte tout changement d'algorithme ou de longueur.
        self.assertEqual(pseudonymiser("C-0042", SECRET), "435cb268304b835a")

    def test_format_16_hexadecimaux(self):
        self.assertRegex(pseudonymiser("C-0001", SECRET), r"^[0-9a-f]{16}$")

    def test_stable(self):
        self.assertEqual(pseudonymiser("C-0042", SECRET), pseudonymiser("C-0042", SECRET))

    def test_cartes_differentes_pseudonymes_differents(self):
        pseudos = {pseudonymiser(f"C-{i:04d}", SECRET) for i in range(1, 501)}
        self.assertEqual(len(pseudos), 500)

    def test_secret_different_pseudonyme_different(self):
        self.assertNotEqual(pseudonymiser("C-0042", SECRET), pseudonymiser("C-0042", b"autre-secret"))

    def test_aucun_numero_en_clair(self):
        for i in range(1, 501):
            self.assertIsNone(re.match(r"^C-\d+", pseudonymiser(f"C-{i:04d}", SECRET)))

    def test_secret_absent_ou_vide(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            with self.assertRaises(RuntimeError):
                charger_secret()
        with mock.patch.dict(os.environ, {"PAYTANJA_SECRET": ""}, clear=True):
            with self.assertRaises(RuntimeError):
                charger_secret()

    def test_secret_lu_depuis_l_environnement(self):
        with mock.patch.dict(os.environ, {"PAYTANJA_SECRET": "secret-de-test"}, clear=True):
            self.assertEqual(charger_secret(), SECRET)


if __name__ == "__main__":
    unittest.main()
