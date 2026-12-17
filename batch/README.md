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

## Fichiers présents

| Fichier | Rôle | Tâche |
| --- | --- | --- |
| `iceberg/tables.sql` | Définition des 6 tables | T13 |
| `iceberg/creer_tables.py` | Crée les tables et affiche leur contenu (relançable sans perte) | T13 |
| `tests/test_tables.py` | Colonnes conformes aux contrats, partitions, relance, `MERGE` (entrepôt temporaire) | T13 |
| `ingestion_bronze/ingestion_transactions.py` | Copie en continu le topic `transactions` dans Bronze, sans doublon | T14 |
| `tests/test_ingestion_transactions.py` | Rejeu, doublons, messages incomplets (entrepôt temporaire) | T14 |
| `tests/verifier_bronze.py` | Compare Bronze à Kafka : doublons et transactions manquantes | T14, T15 |
| `tests/test_redemarrage.py` | Tue le job 6 fois en plein micro-batch, le relance et contrôle Bronze | T15 |

## Fichiers qui seront ajoutés

L'ingestion Bronze des alertes, un job par étape du DAG, le DAG, la requête d'évaluation, ainsi que, dans ce README, les sections « Résultats de l'évaluation » (tableau par règle) et « Limites ».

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

## Tables Iceberg (T13)

```bash
cd infra
docker compose --profile spark up -d spark
docker compose exec spark spark-submit /opt/paytanja/batch/iceberg/creer_tables.py   # « 6 tables prêtes. »
docker compose exec spark spark-submit /opt/paytanja/batch/tests/test_tables.py      # 6 tests, OK
```

| Table | Contenu | Partition |
| --- | --- | --- |
| `bronze.transactions` | Transactions telles que reçues + `ingested_at` ; `timestamp` en texte | `days(ingested_at)` |
| `bronze.alertes` | Alertes reçues + `ingested_at` ; une ligne par `(tx_id, regle)` | `days(ingested_at)` |
| `silver.transactions` | Transactions typées, dédoublonnées, valides, avec `jour` | `jour` |
| `silver.rejets` | Lignes refusées par Silver, avec `raison` | `jour` |
| `gold.kpi_jour_ville` | Par jour et ville : nombre, montant total, alertes par règle | `jour` |
| `gold.moyenne_carte` | Moyenne par carte (`contrats/gold_moyenne_carte.md`) | aucune (environ 500 lignes) |

## Ingestion Bronze des transactions (T14)

```bash
cd infra
docker compose exec spark spark-submit /opt/paytanja/batch/ingestion_bronze/ingestion_transactions.py   # en continu, Ctrl+C pour arrêter
docker compose exec spark spark-submit /opt/paytanja/batch/tests/verifier_bronze.py                     # « BRONZE OK »
docker compose exec spark spark-submit /opt/paytanja/batch/tests/test_ingestion_transactions.py         # 6 tests, OK
```

Toutes les 10 s, le job lit les nouveaux messages de `transactions`, ajoute `ingested_at` et les fusionne dans `bronze.transactions`.

- **Checkpoint** (`/opt/paytanja-data/checkpoints/bronze_transactions`) : il retient les positions lues dans Kafka. Après un arrêt, le job reprend là : rien n'est perdu.
- **`MERGE` sur `tx_id`** : Spark peut rejouer le dernier micro-batch après un plantage (« au moins une fois »). Les lignes déjà présentes sont ignorées.
- **`dropDuplicates` avant le `MERGE`** : si un même micro-batch contient deux fois un `tx_id` absent de la table, le `MERGE` insérerait les deux.
- **Lignes invalides** : un montant négatif ou un champ illisible (mis à `null`) est gardé, Silver le rejettera. Seul un message sans `tx_id` est écarté, car il ne peut pas être dédoublonné ; il est compté dans la sortie du job (`sans_tx_id`).
- **Lecture depuis le début du topic** au premier démarrage, par lots de 50 000 messages au plus.

Résultats du 17 déc. 2026, producteur à 25 tx/s :

| Essai | Résultat |
| --- | --- |
| Premier lancement (38 065 messages en attente) | 0 doublon, 0 manquante |
| Job tué (`kill -9`) puis relancé | 0 doublon, 0 manquante |
| Checkpoint supprimé, tout le topic relu (44 054 messages) | 928 lignes ajoutées (les nouvelles), 0 doublon, 0 manquante |

Limites :

- Chaque micro-batch crée un fichier, soit environ 8 600 par jour en continu : un compactage est à prévoir dans le DAG.
- Le `MERGE` compare avec toute la table : il ralentira quand elle grossira.
- Si les topics Kafka sont supprimés puis recréés, supprimer aussi ce checkpoint, sinon il pointe vers des messages qui n'existent plus. Bronze n'est pas touché.

## Test de redémarrage de Bronze (T15)

Kafka et le producteur doivent tourner. Durée : environ 7 minutes. Le test utilise un entrepôt et un checkpoint temporaires.

```bash
cd infra
docker compose exec spark python3 /opt/paytanja/batch/tests/test_redemarrage.py   # « REDEMARRAGE OK »
```

Le job est tué (`SIGKILL`) 6 fois au milieu d'un micro-batch, puis relancé. Résultats du 17 déc. 2026 :

| Moment de l'arrêt | Lignes écrites avant l'arrêt | Checkpoint à jour | Lignes ajoutées au rejeu |
| --- | --- | --- | --- |
| Début du lot 1 | 0 | non | 14 143 |
| Au hasard, lot 2 | 0 | non | 1 391 |
| Après l'écriture, lot 3 | 1 325 | non | **0** |
| Début du lot 4 | 0 | non | 1 184 |
| Au hasard, lot 5 | 0 | non | 1 187 |
| Après l'écriture, lot 6 | 1 218 | non | **0** |

Bilan : 72 816 lignes, 72 816 `tx_id` distincts, **0 doublon, 0 transaction manquante**.

- **Arrêt avant l'écriture** (lots 1, 2, 4, 5) : le checkpoint fait rejouer le lot, rien n'est perdu. Iceberg écrit tout le lot ou rien : jamais une moitié.
- **Arrêt après l'écriture, avant la mise à jour du checkpoint** (lots 3 et 6) : le lot est rejoué alors qu'il est déjà dans la table. Le `MERGE` n'ajoute aucune ligne. Un simple `INSERT` aurait créé 2 543 doublons.

Ce test couvre l'ingestion Bronze seule. Le test de bout en bout (règles, alertes, Cassandra) relève de T32.

## Choix justifiés

- **Bronze fidèle.** Aucune colonne obligatoire et `timestamp` gardé en texte : une ligne incomplète ou une date illisible est conservée. Si une règle de nettoyage est fausse, Silver se recalcule depuis Bronze.
- **Partitions.** Bronze est rangé par jour d'arrivée (écriture en continu). Silver et les indicateurs sont rangés par `jour` de la transaction (UTC) : le DAG remplace la partition du jour, ce qui le rend idempotent.
- **`silver.rejets`.** Les lignes invalides restent consultables et permettent de calculer le taux de rejet du contrôle qualité. `jour` y est le jour traité par le DAG, car la date de la ligne peut être illisible.
- **`NOT NULL` dans Gold seulement.** Une écriture incomplète échoue au lieu de publier un Gold faux. Dans Silver, c'est le contrôle qualité qui vérifie et explique l'erreur.
- **`montant_total` en `decimal(18,2)`.** Une somme de `double` dépend de l'ordre d'addition et peut changer au dernier chiffre entre deux relances.
- **20 fichiers de métadonnées gardés pour Bronze.** L'ingestion crée une version de la table à chaque micro-batch.

Limite : `creer_tables.py` ne modifie pas une table existante. Pour changer une colonne, faire un `ALTER TABLE` et mettre à jour `tables.sql`.
