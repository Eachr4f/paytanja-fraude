# batch/ : partie données et batch (Soulaiman, Member 2)

## Rôle dans le projet

Cette partie garantit la **fiabilité** : un historique sans doublon, des données nettoyées, des indicateurs quotidiens et la mesure de la qualité des règles. Elle produit aussi la table Gold « moyenne par carte », seul lien avec la partie temps réel.

## Responsabilités

Points de la grille couverts : historique Iceberg sans doublon (2), DAG Airflow idempotent avec contrôle qualité (2), précision et rappel avec analyse critique (2).

1. **Historique (Bronze)** : écrire les transactions dans Iceberg sans doublon après redémarrage, avec un checkpoint et `foreachBatch` faisant un `MERGE` sur `tx_id`. Conserver aussi les alertes (nécessaires aux indicateurs et à l'évaluation).
2. **DAG Airflow quotidien** : Bronze → Silver → Gold, **idempotent**, avec **contrôle qualité bloquant**.
3. **Gold** : par jour et par ville, nombre de transactions, montant total et nombre d'alertes par règle ; moyenne par carte.
4. **Évaluation** : précision et rappel de chaque règle, calculés par une requête Spark sur Silver à partir de `fraude_injectee`, avec une analyse critique en 10 lignes.
5. **Coordination** : Compose commun, installation en une commande, assemblage du README et du rapport.

Définitions de l'énoncé : la **précision** est la part des alertes qui sont de vraies fraudes ; le **rappel** est la part des fraudes injectées qui ont déclenché une alerte.

Points à justifier dans ce README : rôle de chaque couche, clé de dédoublonnage, méthode d'idempotence, liste et seuils du contrôle qualité, fenêtre de calcul de la moyenne par carte, ce qui ne marche pas.

## Sous-dossiers prévus

| Dossier | Contenu prévu |
| --- | --- |
| `iceberg/` | Définition des tables Bronze, Silver, Gold |
| `ingestion_bronze/` | Écriture en continu de l'historique : transactions, alertes |
| `dags/` | Le DAG Airflow quotidien |
| `jobs/` | Étapes du DAG : Bronze → Silver, contrôle qualité, Silver → Gold |
| `evaluation/` | Calcul de la précision et du rappel |
| `tests/` | Vérifications : absence de doublon, idempotence, contrôle qualité |

## Fichiers qui seront ajoutés

Définition des tables, un job par étape du DAG, le DAG, la requête d'évaluation, ainsi que, dans ce README, les sections « Choix justifiés », « Résultats de l'évaluation » (tableau par règle) et « Limites ».

## Conventions

- **Idempotence** : chaque étape du DAG remplace la partition du jour, elle n'ajoute jamais à l'aveugle. Relancer deux fois donne le même résultat.
- Le DAG est paramétré par la date logique d'exécution.
- Le contrôle qualité **échoue explicitement** : mieux vaut aucun Gold qu'un Gold faux.
- Le champ `fraude_injectee` n'est utilisé que par l'évaluation.
- Noms de tables : `bronze.*`, `silver.*`, `gold.*`.
- Un commit par fonctionnalité (`feat(batch): ...`).

## Interactions

| Avec | Nature |
| --- | --- |
| `streaming/` (Achraf) | **Consomme** les topics `transactions` et `alertes`. **Fournit** la table Gold « moyenne par carte » |
| `dashboard/` | Peut fournir les indicateurs de la veille (facultatif) |
| `contrats/` | Rédige le contrat Gold, consomme ceux des messages |
| `infra/` | Utilise Spark, Iceberg, Airflow |
| `docs/` | Fournit les résultats d'évaluation du rapport |

Tant que les alertes de la partie temps réel n'existent pas, tester avec des alertes de remplacement conformes au contrat.
