"""Pseudonymisation de carte_id (T12, bonus A9.1).

HMAC-SHA256 avec un secret, tronqué à 16 caractères hexadécimaux
(contrats/transaction.md). La même carte donne toujours le même pseudonyme,
donc l'ordre par partition, la rafale et la moyenne par carte restent valides.
Un simple SHA-256 serait inutile : avec 500 cartes possibles, on le casse en
essayant toutes les valeurs. Le secret n'est jamais dans le code.
"""
import hashlib
import hmac
import os

LONGUEUR = 16  # caractères hexadécimaux, figés par le contrat


def charger_secret() -> bytes:
    """Lit PAYTANJA_SECRET dans l'environnement. Échoue si elle est absente ou vide."""
    secret = os.environ.get("PAYTANJA_SECRET", "")
    if not secret:
        raise RuntimeError(
            "PAYTANJA_SECRET absente ou vide : copier infra/.env.example vers infra/.env "
            "et y renseigner un secret (voir infra/README.md)."
        )
    return secret.encode("utf-8")


def pseudonymiser(carte_id: str, secret: bytes) -> str:
    """Retourne le pseudonyme (16 hex) de carte_id."""
    return hmac.new(secret, carte_id.encode("utf-8"), hashlib.sha256).hexdigest()[:LONGUEUR]
