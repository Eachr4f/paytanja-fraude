# Contrat : transaction

Message du topic `transactions`. Format JSON, un message par transaction.

- **Topic** : `transactions` (6 partitions, réplication 3, `min.insync.replicas=2`)
- **Clé du message** : `carte_id` (toutes les transactions d'une carte vont dans la même partition)
- **Producteur** : `streaming/producteur/`
- **Consommateurs** : Spark Structured Streaming (règles, Cassandra), ingestion Bronze, dashboard

## Champs

| Champ | Type | Obligatoire | Description |
| --- | --- | --- | --- |
| `tx_id` | string | oui | Identifiant unique : `T-` suivi de 12 caractères hexadécimaux aléatoires. Clé de déduplication (Bronze). Jamais un compteur (collisions après redémarrage du producteur). |
| `carte_id` | string | oui | Pseudonyme de la carte : 16 caractères hexadécimaux (HMAC-SHA256 tronqué, secret hors dépôt). Jamais le numéro en clair. 500 cartes distinctes. |
| `montant` | double | oui | Montant en MAD, strictement positif. |
| `ville` | string | oui | Une des 6 villes ci-dessous, orthographe exacte. |
| `commercant_id` | string | oui | `M-` suivi de 3 chiffres (`M-001` à `M-100`). 100 commerçants. |
| `timestamp` | string | oui | Heure de la transaction (event time). ISO 8601 UTC, millisecondes, suffixe `Z`. |
| `fraude_injectee` | string | oui | Type de fraude injectée. **Évaluation uniquement.** Valeurs ci-dessous. |

## Villes autorisées (proposition, coordonnées approximatives)

| `ville` | Latitude | Longitude |
| --- | --- | --- |
| Tanger | 35.7595 | -5.8340 |
| Casablanca | 33.5731 | -7.5898 |
| Rabat | 34.0209 | -6.8416 |
| Marrakech | 31.6295 | -7.9811 |
| Agadir | 30.4278 | -9.5981 |
| Fes | 34.0331 | -5.0003 |

Le fichier `streaming/reference/villes.csv` reprend ce tableau. Noms sans accent.

## `fraude_injectee`

Valeurs autorisées : `aucune`, `montant_anormal`, `rafale`, `commercant_risque`, `voyage_impossible`.

**Règle d'or** : ce champ n'est jamais lu par une règle de détection, ni par le calcul de la moyenne par carte. Il sert uniquement à l'évaluation.

Marquage :
- `montant_anormal` : la transaction au montant supérieur à 10 fois la moyenne de la carte.
- `rafale` : toutes les transactions de la série injectée. Le rappel par transaction est donc plus bas que le rappel réel (la règle alerte à partir de la 6e) ; l'évaluation calcule aussi un rappel par incident.
- `commercant_risque` : les transactions frauduleuses injectées chez un commerçant surveillé. Les transactions honnêtes chez ce commerçant valent `aucune`.
- `voyage_impossible` : la seconde transaction de la paire (celle qui déclenche la règle).
- `aucune` : toute autre transaction.

## Exemple

```json
{
  "tx_id": "T-3f9a1c07be52",
  "carte_id": "a91f03c7e2b4d815",
  "montant": 4500.0,
  "ville": "Tanger",
  "commercant_id": "M-013",
  "timestamp": "2026-12-07T10:15:30.123Z",
  "fraude_injectee": "montant_anormal"
}
```

## Garanties

- Producteur fiable : `acks=all`, idempotence.
- Au moins 20 transactions par seconde, 500 cartes, 6 villes, 100 commerçants.
