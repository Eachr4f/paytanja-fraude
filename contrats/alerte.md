# Contrat : alerte

Message du topic `alertes`. Format JSON, une alerte par transaction et par règle.

- **Topic** : `alertes` (6 partitions, réplication 3, `min.insync.replicas=2`)
- **Clé du message** : `tx_id`
- **Producteur** : `streaming/spark/`
- **Consommateurs** : ingestion Bronze des alertes, évaluation, dashboard

## Champs

| Champ | Type | Obligatoire | Description |
| --- | --- | --- | --- |
| `tx_id` | string | oui | Transaction concernée (identique à `transaction.tx_id`). Pour la rafale : la dernière transaction de la fenêtre. |
| `regle` | string | oui | `montant_anormal`, `rafale`, `commercant_risque` ou `voyage_impossible`. |
| `score` | double | oui | Entre 0 et 1. Règles simples : 1.0 quand la règle se déclenche. |
| `timestamp_alerte` | string | oui | Heure d'émission. ISO 8601 UTC, millisecondes, suffixe `Z`. Latence = `timestamp_alerte - transaction.timestamp`. |

## Exemple

```json
{
  "tx_id": "T-3f9a1c07be52",
  "regle": "montant_anormal",
  "score": 1.0,
  "timestamp_alerte": "2026-12-07T10:15:32.480Z"
}
```

## Garanties et obligations des consommateurs

- Publication en **au moins une fois** : une alerte peut être réémise après un redémarrage, ou plusieurs fois avec les fenêtres glissantes de la rafale.
- Les consommateurs **dédupliquent sur `(tx_id, regle)`**.
- `timestamp_alerte` arrive en chaîne ISO : l'ingestion Bronze le convertit en `timestamp`.
- Le champ `fraude_injectee` n'apparaît jamais dans une alerte.
