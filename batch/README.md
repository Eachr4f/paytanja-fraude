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
| `iceberg/tables.sql` | Définition des 7 tables | T13, T34 |
| `iceberg/creer_tables.py` | Crée les tables et affiche leur contenu (relançable sans perte) | T13 |
| `tests/test_tables.py` | Colonnes conformes aux contrats, partitions, relance, `MERGE` (entrepôt temporaire) | T13 |
| `ingestion_bronze/ingestion_transactions.py` | Copie en continu le topic `transactions` dans Bronze, sans doublon | T14 |
| `tests/test_ingestion_transactions.py` | Rejeu, doublons, messages incomplets (entrepôt temporaire) | T14 |
| `ingestion_bronze/ingestion_alertes.py` | Copie en continu le topic `alertes` dans Bronze, sans doublon sur `(tx_id, regle)` | T25 |
| `tests/test_ingestion_alertes.py` | Alerte réémise, plusieurs règles par paiement, date illisible (entrepôt temporaire) | T25 |
| `jobs/bronze_vers_silver.py` | Nettoie un jour de Bronze vers Silver et `silver.rejets` (idempotent) | T26 |
| `dags/paytanja_quotidien.py` | DAG Airflow quotidien : Silver, contrôle qualité, Gold | T26, T27, T28 |
| `tests/test_bronze_vers_silver.py` | Règles de rejet, retardataires, doublons, idempotence (entrepôt temporaire) | T26 |
| `jobs/controle_qualite.py` | Contrôle qualité bloquant de Silver pour un jour | T27 |
| `tests/test_controle_qualite.py` | Un jour propre passe, chaque défaut fait échouer (entrepôt temporaire) | T27 |
| `tests/demo_echec_qualite.py` | Démonstration : injecte des lignes fausses dans Bronze, puis les retire | T27 |
| `jobs/silver_vers_gold.py` | Calcule les indicateurs du jour et la moyenne par carte (Gold) | T28 |
| `tests/test_silver_vers_gold.py` | Indicateurs, moyenne, fenêtre, exclusion des fraudes, relance (entrepôt temporaire) | T28 |
| `tests/verifier_bronze.py` | Compare Bronze à Kafka (`transactions` ou `alertes`) : doublons et messages manquants | T14, T15, T25 |
| `tests/test_redemarrage.py` | Tue le job 6 fois en plein micro-batch, le relance et contrôle Bronze | T15 |
| `evaluation/evaluation.py` | Précision et rappel de chaque règle sur une période, écrits dans `gold.evaluation` | T34 |
| `tests/test_evaluation.py` | VP, FP, FN, division par zéro, rafale par incident, période, relance (entrepôt temporaire) | T34 |
| `evaluation/effet_seuils.py` | Recalcule les deux règles obligatoires avec d'autres seuils, sur la même période (lecture seule) | T35 |
| `tests/test_effet_seuils.py` | Montant et rafale par seuil, fausse alerte sur carte calme (entrepôt temporaire) | T35 |

## Fichiers qui seront ajoutés

La section « Limites » d'ensemble (T43).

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
docker compose exec spark spark-submit /opt/paytanja/batch/iceberg/creer_tables.py   # « 7 tables prêtes. »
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
| `gold.evaluation` | Précision et rappel par règle et par période évaluée (T34) | aucune (4 lignes par période) |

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

## Ingestion Bronze des alertes (T25)

```bash
cd infra
docker compose exec spark spark-submit /opt/paytanja/batch/ingestion_bronze/ingestion_alertes.py       # en continu, Ctrl+C pour arrêter
docker compose exec spark spark-submit /opt/paytanja/batch/tests/verifier_bronze.py alertes          # « BRONZE OK »
docker compose exec spark spark-submit /opt/paytanja/batch/tests/test_ingestion_alertes.py           # 5 tests, OK
```

Même mécanisme que T14 (checkpoint, `foreachBatch`, `MERGE`), avec deux différences :

- **Clé `(tx_id, regle)`.** Le topic est publié « au moins une fois » : une alerte peut arriver plusieurs fois (redémarrage du job d'Achraf, fenêtres glissantes de la rafale). Elle n'est gardée qu'une fois. Un même paiement peut en revanche avoir plusieurs alertes justes, une par règle : un paiement de 99 999 MAD chez un commerçant surveillé a une ligne `montant_anormal` et une ligne `commercant_risque`.
- **`timestamp_alerte` converti en date** dès Bronze, comme le prévoit `contrats/alerte.md`. Une date illisible devient `null` mais la ligne est gardée. Une alerte sans `tx_id` ou sans `regle` est écartée et comptée (`sans_cle`).

La première alerte reçue est gardée : si la même alerte revient avec un autre `timestamp_alerte`, la première heure reste, ce qui convient pour mesurer la latence.

Résultats du 19 déc. 2026, avec le producteur et les règles « montant anormal », « commerçant à risque » et « rafale » :

| Essai | Résultat |
| --- | --- |
| Premier lancement | 602 alertes, 0 doublon, 0 manquante |
| Job tué (`kill -9`) puis relancé | 809 alertes, 0 doublon, 0 manquante |
| Checkpoint supprimé, tout le topic relu (892 messages) | 1 129 alertes, 0 doublon, 0 manquante |

Répartition après 10 minutes : 829 `commercant_risque`, 150 `rafale`, 32 `montant_anormal`.

## DAG quotidien : Bronze → Silver (T26)

Chaque nuit à 01:00 UTC, Airflow traite **la veille** : il prend les transactions de ce jour dans Bronze, les nettoie et les range dans Silver.

```mermaid
flowchart LR
    K[(Kafka<br/>transactions)] -->|en continu, T14| B[(bronze.transactions)]
    B -->|chaque nuit, T26| J[bronze_vers_silver.py<br/>jour J]
    J -->|lignes valides| S[(silver.transactions<br/>partition J)]
    J -->|lignes refusées + raison| R[(silver.rejets<br/>partition J)]
    S -.->|contrôle T27 puis Gold T28| G[(gold.*)]
```

```bash
cd infra
docker compose --profile airflow up -d airflow                                                    # http://localhost:8080
docker compose exec airflow airflow dags trigger paytanja_quotidien --conf '{"jour": "2026-12-19"}'  # un jour précis
docker compose exec spark spark-submit /opt/paytanja/batch/tests/test_bronze_vers_silver.py       # 7 tests, OK
```

Dans l'interface : DAG `paytanja_quotidien`, bouton **Trigger**, champ `jour`. Vide : la veille.

### Le DAG

| Réglage | Valeur | Pourquoi |
| --- | --- | --- |
| Planification | `0 1 * * *` (01:00 UTC) | Les paiements de la veille sont arrivés dans Bronze |
| Jour traité | paramètre `jour`, sinon la veille du lancement | Relancer un jour précis à la main |
| `catchup` | `False` | Après une semaine d'arrêt, Airflow ne relance pas 7 jours d'un coup ; on relance à la main les jours voulus |
| `max_active_runs` | 1 | Deux exécutions n'écrivent jamais en même temps dans les mêmes tables |
| `retries` | 1, après 2 minutes | Une panne passagère (mémoire, disque) ne fait pas échouer la nuit |
| Lancement de Spark | `BashOperator` + `spark-submit` | Spark est installé dans l'image Airflow ; aucun service en plus |

### Ce que fait le job pour le jour J

```mermaid
flowchart TD
    A[Ligne de Bronze] --> D{Date lisible<br/>et pas dans le futur ?}
    D -->|oui| JP[jour = date du paiement]
    D -->|non| JA[jour = date d'arrivée dans Bronze]
    JP --> F{jour = J ?}
    JA --> F
    F -->|non| X[Ignorée : traitée un autre jour]
    F -->|oui| C{Tous les contrôles passent<br/>et première arrivée du tx_id ?}
    C -->|oui| S[(silver.transactions)]
    C -->|non| R[(silver.rejets<br/>avec la raison)]
```

1. **Typage** : `timestamp` (texte) devient une vraie date.
2. **Contrôles** (`contrats/transaction.md`). Une ligne peut avoir plusieurs raisons, séparées par des virgules :

| Raison | Condition |
| --- | --- |
| `tx_id invalide` | Pas de la forme `T-` + 12 caractères hexadécimaux |
| `carte_id invalide` | Pas 16 caractères hexadécimaux |
| `montant invalide` | Nul ou inférieur ou égal à 0 |
| `ville inconnue` | Hors des 6 villes |
| `commercant_id invalide` | Hors de `M-001` à `M-100` |
| `date illisible` / `date dans le futur` | Texte illisible, ou paiement daté plus de 5 minutes après son arrivée |
| `fraude_injectee invalide` | Valeur hors du contrat |
| `doublon` | `tx_id` déjà vu : la première arrivée est gardée |

3. **`fraude_injectee` est gardé** dans Silver : l'évaluation (T34) en a besoin. Aucun contrôle ni calcul de Silver ne s'en sert pour décider.

### Choix justifiés

- **Jour du paiement, pas jour d'arrivée.** Un paiement de 23:59:59 qui arrive à 00:00:05 appartient à la veille. C'est arrivé en vrai : les 32 667 paiements du 16 sont tous arrivés dans Bronze le 17, et 29 987 paiements du 17 ne sont arrivés que le 19. Une ligne sans date fiable est rattachée à son jour d'arrivée, pour être rejetée une fois et une seule.
- **Lecture de Bronze à partir du jour J** (`ingested_at >= J`). Un paiement n'arrive jamais avant d'avoir eu lieu : les partitions plus anciennes ne sont pas lues. Il n'y a pas de borne haute : relancer un jour plus tard récupère les retardataires.
- **Idempotence par remplacement.** Les deux tables sont réécrites pour le jour J seulement, en une opération Iceberg chacune (`overwrite` filtré sur `jour = J`). Un `INSERT INTO` doublerait les lignes à chaque relance. Si Bronze n'a plus rien pour J, la relance vide aussi J dans Silver.
- **Rejets gardés, pas supprimés.** Ils restent consultables avec leur raison et serviront au taux de rejet du contrôle qualité (T27).

### Résultats du 20 déc. 2026

| Jour | Bronze | `silver.transactions` | `silver.rejets` |
| --- | --- | --- | --- |
| 16 déc. | 32 667 | 32 667 | 0 |
| 17 déc. | 44 740 | 44 740 | 0 |
| 18 déc. (lancement automatique de 01:00) | 0 | 0 | 0 |
| 19 déc. | 36 475 | 36 475 | 0 |

- **Idempotence** : le 19 a été traité 3 fois par le DAG. Après la dernière relance, le contenu de Silver (somme d'empreintes de toutes les colonnes, par jour) est **identique au chiffre près**.
- **Cohérence** : pour chaque jour, Silver + rejets = Bronze.
- **Aucun rejet** dans les vraies données : le producteur ne crée que des lignes conformes. Les 7 tests couvrent chaque règle de rejet. La démonstration d'une ligne invalide se fera avec le contrôle qualité (T27).

Limites :

- Les deux tables sont écrites l'une après l'autre : si le job s'arrête entre les deux, Silver est à jour mais pas les rejets. La relance du jour remet tout en ordre.
- Une ligne qui arrive après le traitement de son jour n'entre dans Silver qu'à la prochaine relance de ce jour.

## Contrôle qualité bloquant (T27)

La tâche `controle_qualite` s'exécute après `bronze_vers_silver`. Elle relit Silver pour le jour traité et **échoue si un seul contrôle n'est pas respecté**. Airflow ne lance alors pas `silver_vers_gold` (marquée `upstream_failed`) : Gold n'est pas recalculé et garde la version de la veille. Mieux vaut aucun Gold qu'un Gold faux.

```mermaid
flowchart LR
    S[bronze_vers_silver] --> Q{controle_qualite}
    Q -->|tous les contrôles OK| G[silver_vers_gold<br/>T28]
    Q -->|un contrôle échoue| X[Arrêt du DAG<br/>Gold inchangé]
    style X fill:#f8d7da,stroke:#c0392b
    style G fill:#d4edda,stroke:#27ae60
```

```bash
cd infra
docker compose exec spark spark-submit /opt/paytanja/batch/jobs/controle_qualite.py --jour 2026-12-19   # « CONTROLE QUALITE REUSSI »
docker compose exec spark spark-submit /opt/paytanja/batch/tests/test_controle_qualite.py               # 10 tests, OK
```

### Les contrôles

| Contrôle | Seuil | Ce qu'il détecte |
| --- | --- | --- |
| Silver du jour non vide | > 0 ligne | Producteur ou ingestion arrêtés toute la journée |
| `tx_id` en double | 0 | Dédoublonnage défaillant |
| Champ obligatoire nul | 0 | Ligne incomplète passée dans Silver |
| Montant ≤ 0 | 0 | Montant invalide passé dans Silver |
| Ville inconnue | 0 | Ville hors des 6 du contrat |
| Date hors du jour traité | 0 | Erreur de partitionnement |
| `fraude_injectee` hors contrat | 0 | Valeur inconnue, qui fausserait l'évaluation |
| Taux de rejet | ≤ 5 % | Source en panne : trop de lignes refusées par le nettoyage |

- **Les contrôles ne réutilisent pas le code du nettoyage.** Ils relisent Silver avec leurs propres règles : si `bronze_vers_silver.py` laisse passer une ligne fausse, le contrôle la voit. Les sept premiers contrôles vérifient donc que le nettoyage a bien fait son travail ; le taux de rejet vérifie que la source est saine.
- **Le seuil de 5 %.** Quelques rejets sont normaux (une ligne mal formée de temps en temps). Au-delà, c'est le signe d'une panne en amont (producteur modifié, contrat non respecté) : publier des indicateurs calculés sur 90 % des données induirait le service des risques en erreur.
- **Pas de relance automatique** (`retries=0`) : des données fausses le restent, relancer ne servirait à rien.
- **Code de sortie 1** en cas d'échec. Le code 99 marquerait la tâche « sautée » au lieu d'« échouée ».
- **Un jour sans données échoue.** Si le producteur n'a pas tourné la veille, le lancement automatique de 01:00 est en échec : il n'y a rien de fiable à publier.

### Démonstration de l'échec volontaire

```mermaid
sequenceDiagram
    participant D as demo_echec_qualite.py
    participant B as Bronze
    participant A as Airflow
    participant S as Silver
    D->>B: 200 paiements valides + 20 montants négatifs (1er déc.)
    A->>S: bronze_vers_silver : 200 valides, 20 rejets
    A->>A: controle_qualite : taux de rejet 9,09 % > 5 %
    Note over A: Tâche en échec, la suite du DAG n'est pas lancée
    D->>B: --nettoyer : lignes de démonstration retirées
```

```bash
cd infra
docker compose exec spark spark-submit /opt/paytanja/batch/tests/demo_echec_qualite.py              # injecte dans Bronze
docker compose exec airflow airflow dags trigger paytanja_quotidien --conf '{"jour": "2026-12-01"}'   # ou Trigger dans l'interface
docker compose exec spark spark-submit /opt/paytanja/batch/tests/demo_echec_qualite.py --nettoyer   # remet en état
```

Résultat du 20 déc. 2026, dans le journal de la tâche :

```text
Contrôle qualité du 2026-12-01 : 200 lignes dans Silver, 20 rejets
  [OK] Silver du jour non vide : 200 (seuil > 0)
  [OK] Montants <= 0 : 0 (seuil 0)
  ...
  [ECHEC] Taux de rejet : 9.09% (seuil <= 5%)
CONTROLE QUALITE ECHOUE : Taux de rejet
```

Le même jour, le DAG lancé pour le 19 décembre (36 475 lignes, 0 rejet) a réussi ses deux tâches.

**Pourquoi un taux de rejet et pas un montant négatif dans Silver ?** Le nettoyage (T26) met déjà les montants négatifs dans `silver.rejets` : un seul montant négatif n'atteint jamais Silver. La démonstration réaliste est donc une source qui envoie beaucoup de lignes fausses. Le cas d'un montant négatif arrivé jusqu'à Silver (erreur dans le nettoyage) est couvert par le test `test_montant_negatif`.

Limite : quand le contrôle échoue, Silver contient déjà le jour, avec les données suspectes. Seul Gold est protégé. Après correction de la source, relancer le DAG pour ce jour.

## Silver → Gold (T28)

La tâche `silver_vers_gold` est la dernière du DAG. Elle ne s'exécute que si le contrôle qualité a réussi. Elle produit les deux tables Gold à partir de Silver.

```mermaid
flowchart LR
    S[(silver.transactions)] --> J[silver_vers_gold.py<br/>jour J]
    A[(bronze.alertes)] -->|jointure sur tx_id| J
    J -->|partition J remplacée| K[(gold.kpi_jour_ville)]
    J -->|table remplacée en entier| M[(gold.moyenne_carte)]
    M -->|relue à chaque micro-batch| R[règle montant anormal<br/>streaming, Achraf]
    style M fill:#fff3cd,stroke:#b7950b
```

```bash
cd infra
docker compose exec airflow airflow dags trigger paytanja_quotidien --conf '{"jour": "2026-12-19"}'   # les 3 tâches
docker compose exec spark spark-submit /opt/paytanja/batch/jobs/silver_vers_gold.py --jour 2026-12-19  # Gold seul
docker compose exec spark spark-submit /opt/paytanja/batch/tests/test_silver_vers_gold.py              # 11 tests, OK
```

### `gold.kpi_jour_ville` : les indicateurs du service des risques

Une ligne par jour et par ville : nombre de transactions, montant total et nombre d'alertes de chaque règle.

- **Chaque alerte est rattachée à sa transaction** par `tx_id` : elle compte dans la ville et le jour du paiement, pas dans ceux de l'alerte. Une alerte dont la transaction n'est pas dans Silver (rejetée) n'est pas comptée.
- **Une alerte par couple `(tx_id, regle)`**, comme le demande le contrat des alertes.
- **Seule la partition du jour J est remplacée**, comme pour Silver : relancer un jour donne le même résultat et ne touche pas les autres jours.

### `gold.moyenne_carte` : la table lue par la partie temps réel

Une ligne par carte, au format de [`contrats/gold_moyenne_carte.md`](../contrats/gold_moyenne_carte.md).

| Choix | Pourquoi |
| --- | --- |
| Fenêtre des **30 jours** qui finissent à J | Suit les habitudes récentes de la carte, sans dépendre d'un seul jour |
| **Médiane** des montants, pas la moyenne (depuis le 22 déc., voir plus bas) | Une fraude non signalée reste dans l'historique : elle gonfle une moyenne, pas une médiane |
| Transactions signalées **« montant anormal » exclues** | Une fraude de 50 000 MAD gonflerait la référence, et la fraude suivante passerait sous le seuil |
| Les **autres alertes gardées** (rafale, commerçant) | Ce sont des paiements au montant normal : les retirer fausserait la moyenne |
| **`fraude_injectee` jamais lu** | C'est la réponse attendue, réservée à l'évaluation : s'en servir serait tricher |
| **Table remplacée en entier, en un seul snapshot** (`overwrite(True)`) | La règle temps réel voit l'ancienne version complète ou la nouvelle, jamais un mélange ; une carte sans transaction depuis 30 jours disparaît |
| **Un jour ancien ne remplace pas une moyenne plus récente** | Relancer le 16 après le 19 recalcule les indicateurs du 16, mais garde la moyenne du 19 (le job l'affiche : « inchangée ») |

Carte absente de la table : la règle ne déclenche **aucune alerte** (contrat). C'est le cas d'une carte nouvelle : faux négatif connu, discuté dans l'évaluation.

### Résultats du 21 déc. 2026

DAG lancé pour les 16, 17 et 19 décembre : les 3 tâches réussissent.

| Jour | Transactions (KPI) | Montant total (MAD) | Alertes montant | Rafale | Commerçant |
| --- | --- | --- | --- | --- | --- |
| 16 déc. | 32 667 | 10 982 487,89 | 0 | 0 | 0 |
| 17 déc. | 44 740 | 15 026 573,05 | 0 | 0 | 0 |
| 19 déc. | 36 475 | 12 221 884,31 | 39 | 184 | 1 086 |

Les indicateurs comptent exactement les lignes de Silver. Les 16 et 17, aucune alerte : les règles temps réel n'ont tourné que le 19 au soir (alertes entre 23:25 et 23:38 UTC).

`gold.moyenne_carte`, calculée au 19 décembre (encore avec la moyenne) : **500 cartes**, moyennes de 105,68 à 583,60 MAD (334,20 en moyenne), de 214 à 250 transactions par carte. Les 39 transactions signalées « montant anormal » sont exclues.

**Le premier vrai Gold remplace le faux.** Vérifié avec la vraie règle d'Achraf (`regle_montant.py`), lancée **sans `GOLD_CSV`** sur des topics de test (supprimés ensuite, pour ne pas polluer Bronze ni Cassandra). Pour une carte de moyenne 533,83 MAD, le seuil est de 5 338,34 :

| Transaction | Montant | Attendu | Obtenu |
| --- | --- | --- | --- |
| carte connue | 5 343,34 | alerte | alerte |
| carte connue | 5 338,34 (égalité) | pas d'alerte | pas d'alerte |
| carte connue | 4 804,51 | pas d'alerte | pas d'alerte |
| carte absente de Gold | 99 999 | pas d'alerte | pas d'alerte |

**Le contrôle qualité protège Gold.** Avec la démonstration de T27 (1er décembre) : `controle_qualite` en échec, `silver_vers_gold` en **`upstream_failed`** (non lancée). Les snapshots des deux tables Gold sont restés les mêmes, et aucune ligne du 1er décembre n'y est apparue.

### Médiane au lieu de moyenne (22 déc. 2026)

L'évaluation (T34) a montré la faiblesse de la moyenne : une fraude **non signalée** (règles arrêtées ce jour-là) reste dans l'historique de la carte et gonfle sa référence. Depuis le 22 décembre, `moyenne_montant` contient la **médiane** des montants retenus. Le nom de la colonne et la règle (`montant > 10 × moyenne_montant`) ne changent pas. Décision prise avec Achraf ; `contrats/gold_moyenne_carte.md` est mis à jour.

- **Pourquoi la médiane.** Une fraude à 15 fois le montant habituel, sur 30 paiements, gonfle la moyenne d'environ 50 %, mais ne déplace la médiane que d'un rang. Pas besoin de `fraude_injectee`, ni de deviner quelles transactions sont des fraudes.
- **Exclusion gardée.** Les transactions signalées « montant anormal » restent exclues : la médiane protège contre les fraudes manquées, l'exclusion contre les fraudes connues.
- **Effet sur le seuil.** Les montants honnêtes suivent une loi asymétrique (beaucoup de petits, quelques gros) : la moyenne est au-dessus de la médiane, de 10 % en moyenne sur nos cartes. Avec la médiane, le seuil ×10 est donc un peu plus bas, et les fraudes s'en éloignent davantage.

Vérification rapide sur les vraies données, en lecture seule : Gold calculé au 19 décembre avec l'ancien et le nouveau code, règle ×10 rejouée sur la période de T34 (22 déc., 15:35 → 16:20, 143 fraudes « montant ») :

| Référence | VP | FP | FN | Plus petite fraude | Plus gros paiement honnête |
| --- | --- | --- | --- | --- | --- |
| Moyenne (avant) | 142 | 0 | 1 | ×9,95 | ×2,95 |
| **Médiane (maintenant)** | **143** | **0** | **0** | **×11,81** | ×3,26 |

La fraude manquée `T-009711df6054` (1 857,34 MAD) est détectée : la référence de sa carte passe de 186,65 MAD (moyenne) à 148,79 MAD (médiane), soit 12,48 fois au lieu de 9,95. L'écart entre le plus gros paiement honnête et la plus petite fraude reste large (×3,26 contre ×11,81) : aucune fausse alerte n'apparaît.

Test ajouté : `test_fraude_non_signalee_mediane` (montants 100, 110, 120 et une fraude de 9 000 sans alerte : médiane 115, alors que la moyenne vaudrait 2 332,50).

**Publié le 22 déc. 2026** : `silver_vers_gold.py --jour 2026-12-19` relancé. `gold.moyenne_carte` : 500 cartes, médianes de 96,20 à 543,80 MAD (303,07 en moyenne, contre 334,20 avec la moyenne), aucune valeur nulle ou négative, une seule `date_calcul`. La carte de la fraude manquée a bien 148,79 MAD. Avec la table publiée, la règle ×10 rejouée sur la période de T34 donne 143 VP, 0 FP, 0 FN. Le même passage a intégré les 126 alertes du 19 rattrapées pendant T34 : `kpi_jour_ville` du 19 compte maintenant 41 alertes montant (39 avant), 203 rafale (184), 1 191 commerçant (1 086). Snapshot précédent de `gold.moyenne_carte` (version moyenne) : `2927255765856291944`.

## Évaluation : précision et rappel des règles (T34)

Pour chaque règle, on compare la **réponse attendue** (`fraude_injectee`, gardé dans Silver) aux **alertes reçues** (`bronze.alertes`), transaction par transaction, en les reliant par `tx_id`. C'est le seul code du projet qui lit `fraude_injectee` pour un calcul.

- **Précision** = vrais positifs ÷ alertes de la règle. *« Quand la règle sonne, a-t-elle raison ? »*
- **Rappel** = vrais positifs ÷ fraudes injectées de ce type. *« La règle voit-elle les fraudes ? »*

```mermaid
flowchart LR
    S[(silver.transactions<br/>fraude_injectee)] -->|transactions de la période| E[evaluation.py<br/>--debut --fin]
    A[(bronze.alertes)] -->|jointure sur tx_id| E
    E -->|VP, FP, FN, précision, rappel| G[(gold.evaluation)]
    E -->|tableau| C[console]
```

```bash
cd infra
docker compose exec spark spark-submit /opt/paytanja/batch/evaluation/evaluation.py --debut 2026-12-22T15:35:00 --fin 2026-12-22T16:20:00
docker compose exec spark spark-submit /opt/paytanja/batch/tests/test_evaluation.py   # 11 tests, OK
docker compose exec spark spark-sql -e "SELECT * FROM gold.evaluation ORDER BY debut, regle"
```

### Méthode

| Cas, pour la règle R | Compté comme |
| --- | --- |
| Alerte R sur une transaction marquée R | vrai positif (VP) |
| Alerte R sur une autre transaction (honnête ou autre fraude) | faux positif (FP) |
| Transaction marquée R sans alerte R | faux négatif (FN) |

- **Une période, pas un jour.** Les bornes (UTC, sur l'heure de la transaction) doivent tomber dans le temps où les règles tournaient. Sinon, les fraudes émises quand les règles étaient arrêtées comptent comme manquées et le rappel s'effondre (voir la comparaison plus bas). C'est pourquoi l'évaluation n'est pas une tâche du DAG nocturne : une journée mélange des heures avec et sans règles.
- **Rafale : deux rappels.** Les 7 transactions d'une rafale injectée sont marquées `rafale`, mais la règle n'alerte qu'au-delà de 5 transactions dans la minute. Le rappel **par transaction** est donc bas par construction. Le rappel **par incident** compte une rafale comme détectée si au moins une de ses transactions a reçu une alerte `rafale`. Un incident regroupe les transactions `rafale` d'une même carte séparées de 30 s au plus (le générateur les émet toutes les 5 s) ; il appartient à la période s'il y commence.
- **Précision stricte, et précision « large » en complément.** Au sens strict, une alerte « commerçant » tombée sur une transaction de rafale est fausse : ce n'est pas la fraude que la règle doit voir. La colonne `precision_large` compte juste toute alerte tombée sur une fraude, quel que soit son type.
- **Division par zéro.** Sans alerte (ou sans fraude), la précision (ou le rappel) vaut `null`, affiché « — » : `voyage_impossible`, pas encore livrée (T40), a 0 alerte et 0 fraude.
- **Contrôles avant calcul.** Le job refuse une période vide dans Silver, et signale si Bronze contient des transactions de la période qui ne sont pas encore dans Silver (DAG pas relancé).
- **`gold.evaluation`.** Une ligne par règle et par période. Relancer la même période remplace ses 4 lignes, en un seul snapshot ; les autres périodes sont gardées. Le tableau de bord (T36) pourra la lire.

### Le scénario de mesure (22 déc. 2026)

Les alertes du 19 décembre ne suffisaient pas : les règles n'avaient tourné que 15 minutes, et la règle « montant » utilisait encore le faux Gold (le vrai date du 21). Une collecte dédiée a donc été faite, avec **le vrai Gold**.

```mermaid
sequenceDiagram
    participant P as Producteur (25 tx/s)
    participant R as Règles (montant + commerçant, rafale)
    participant B as Ingestions Bronze
    participant E as evaluation.py
    Note over R: 15:33 démarrage, Gold lu : gold.moyenne_carte, 500 cartes, calculée le 19/12
    P->>R: 15:33:38 → 16:21:42 : 73 002 transactions, 0 échec
    R->>B: 4 680 alertes (topic alertes)
    P->>B: transactions (topic transactions)
    Note over B: Bronze = Kafka : 0 doublon, 0 manquante
    B->>E: DAG du 22/12 : Silver 73 002 lignes, 0 rejet, contrôle qualité réussi
    Note over E: période évaluée 15:35:00 → 16:20:00 (marges au début et à la fin)
```

1. Kafka et Spark démarrés, sans Airflow ni Cassandra (mémoire : environ 6,2 Go sur 7,2 avec les 4 jobs).
2. Les deux ingestions Bronze, avec leurs checkpoints habituels.
3. Les deux jobs de règles d'Achraf, sans modification, avec des **checkpoints neufs** (`CHECKPOINT_DIR`) : ils commencent à la fin du topic et ne rejouent pas la soirée du 19. Au démarrage, `regle_montant.py` affiche `Gold utilisé : table lakehouse.gold.moyenne_carte, 500 cartes, calculée le 2026-12-19`.
4. Le producteur, pendant 48 minutes. Puis arrêt du producteur, 1 minute pour vider les topics, arrêt des jobs.
5. `verifier_bronze.py` (transactions et alertes) : 0 doublon, 0 manquante.
6. `bronze_vers_silver.py` et `controle_qualite.py` pour le 22 décembre, puis l'évaluation sur **15:35:00 → 16:20:00** : 1 min 22 s après le démarrage du producteur (les règles tournaient déjà), et 1 min 42 s avant son arrêt.

Les checkpoints temporaires ont été supprimés ensuite.

### Résultats du 22 déc. 2026 (période 15:35:00 → 16:20:00, 68 392 transactions)

| Règle | Alertes | VP | FP | FN | Précision | Rappel | Précision large |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `montant_anormal` | 142 | 142 | 0 | 1 | **100,0 %** | **99,3 %** | 100,0 % |
| `rafale` (par transaction) | 697 | 409 | 288 | 205 | **58,7 %** | 66,6 % | 59,1 % |
| `rafale` (par incident) | — | — | — | — | — | **100,0 %** (89 sur 89) | — |
| `commercant_risque` | 3 537 | 156 | 3 381 | 0 | **4,4 %** | **100,0 %** | 5,4 % |
| `voyage_impossible` | 0 | 0 | 0 | 0 | — | — | — (pas encore livrée) |

Relancée pour la même période, l'évaluation donne exactement les mêmes lignes dans `gold.evaluation`.

### Ce que montrent les chiffres, sur des cas réels

**Montant anormal : une fraude détectée.** `T-84f7a85f9c88`, 4 851,80 MAD, sur une carte dont la moyenne Gold est 401,37 MAD : 12,09 fois la moyenne, au-dessus du seuil de 10. Transaction à 15:35:55.514, alerte à 15:35:56.540, soit 1,0 s plus tard. Les montants honnêtes ne dépassent jamais 2,95 fois la moyenne Gold, d'où **0 faux positif**.

**Montant anormal : la seule fraude manquée.** `T-009711df6054`, 1 857,34 MAD, carte `1ddba6f32da2d711`. La moyenne Gold de cette carte est 186,65 MAD : le montant vaut **9,95 fois** la moyenne, juste sous le seuil. Or la vraie moyenne de ses paiements honnêtes est 167,74 MAD : le seuil aurait été 1 677,40 et la fraude détectée (11,07 fois). Gold est trop haut parce qu'il contient deux fraudes de cette carte (2 799,35 MAD le 16, 1 923,01 MAD le 19) qui n'ont jamais été exclues : aucune règle ne tournait à ce moment-là, donc aucune alerte. C'est l'effet prévu en T28 : **une fraude non détectée gonfle la moyenne et masque la suivante.** (Ce diagnostic lit `fraude_injectee` : autorisé ici, pour l'évaluation, jamais dans Gold.)

**Rafale : une rafale réelle, minute par minute.** Carte `3a4d595a1125faf7` (moyenne d'environ 3 paiements honnêtes par minute, comme toutes les cartes à 25 tx/s) :

| Heure | `tx_id` | Étiquette | Alerte `rafale` |
| --- | --- | --- | --- |
| 15:50:04.559 | T-a6fc7fb66b7d | aucune | |
| 15:50:29.334 | T-f984a1c0fd53 | aucune | |
| 15:50:34.324 | T-cafe68a32dbd | **rafale** (1re) | |
| 15:50:39.324 | T-5c16acb59a07 | **rafale** | |
| 15:50:44.324 | T-5aff2ccf5b50 | **rafale** | |
| 15:50:49.324 | T-862df4db9cbc | **rafale** (4e) | **oui** : 6 transactions dans la minute |
| 15:50:50.562 | T-15b453f7a62f | aucune | oui (faux positif) |
| 15:50:54.324 | T-418a7a3a01ee | **rafale** | oui |
| 15:50:59.324 | T-6ee2e4b382f6 | **rafale** | oui |
| 15:51:04.324 | T-9835a46aa3fe | **rafale** (7e) | oui |
| 15:51:10.843 | T-1c8ad2dd3173 | aucune | oui (faux positif) |
| 15:51:40.060 | T-ec23f7375994 | aucune | oui (faux positif) |

- L'incident est détecté **15 s** après son début, dès la 4ᵉ transaction et non la 6ᵉ : la carte avait déjà 2 paiements honnêtes dans la minute.
- L'alerte porte sur la **dernière transaction de la fenêtre** (contrat `alerte.md`). Tant que la minute glissante contient plus de 5 transactions, chaque nouveau paiement de la carte reçoit une alerte, y compris les paiements honnêtes qui suivent la rafale. Sur les 288 faux positifs, **285 sont des paiements honnêtes et 284 suivent une rafale de la même carte dans les 60 s**. La règle a bien vu l'incident ; c'est la transaction désignée qui n'est pas celle marquée.
- D'où la différence entre les deux rappels : **66,6 %** des transactions de rafale ont une alerte (les 2 ou 3 premières de chaque série n'en ont jamais), mais **100 %** des 89 rafales sont détectées.

**Commerçant à risque : précision de 4,4 %.** La règle sonne sur **tout** paiement chez les 5 commerçants surveillés (sur 100). Les clients honnêtes y paient aussi : environ 5 % des 68 392 transactions, soit 3 381 fausses alertes, contre 156 fraudes injectées. Le rappel est de 100 % parce que la fraude injectée est définie par le lieu seul (montant honnête chez un commerçant surveillé).

### Pourquoi une période et pas un jour : le 19 décembre

Les mêmes calculs sur les alertes du 19 décembre (règles actives de 23:25 à 23:39, avec l'ancien Gold) :

| Période | `montant_anormal` (rappel) | `rafale` par incident | `commercant_risque` (rappel) |
| --- | --- | --- | --- |
| Toute la journée (00:00 → 23:59:59) | 64,1 % (23 FN) | 64,3 % (27 sur 42) | 49,3 % |
| Pendant les règles (23:26 → 23:37) | 100,0 % (0 FN) | 100,0 % (18 sur 18) | 100,0 % |

Le 19, le producteur a tourné avant le lancement des règles et après leur arrêt (jusqu'à 23:48) : sur la journée entière, les fraudes de ces minutes comptent comme manquées. Le rappel mesure alors les heures de fonctionnement des règles, pas leur qualité. Les trois périodes sont gardées dans `gold.evaluation`.

### Limites

- **Fraudes générées.** Les fraudes viennent d'un générateur, donc sont plus faciles à séparer qu'en vrai : un montant frauduleux vaut au moins 12 fois la moyenne de base, un montant honnête au plus 3 fois. La précision de 100 % de « montant anormal » ne vaut que pour ces données.
- **Échantillon.** 45 minutes : 143 fraudes « montant », 89 rafales, 156 fraudes « commerçant ». Une seule fraude manquée suffit à faire varier le rappel de 0,7 point.
- **Regroupement des rafales.** Il repose sur un écart de 30 s entre transactions `rafale` d'une même carte. Deux rafales injectées sur la même carte à moins de 30 s d'intervalle compteraient pour une : c'est très improbable (une rafale toutes les 30 s environ, sur 500 cartes).
- **Les bords de la période.** Une alerte de rafale peut tomber sur une transaction de la période pour un incident commencé avant ; l'incident n'est pas compté, mais l'alerte l'est. Les marges de début et de fin limitent ce cas.
- **Pas de voyage impossible.** La ligne est vide tant que la règle (T40) et l'injection de ce type de fraude ne sont pas livrées. Il suffira de relancer l'évaluation sur une nouvelle collecte.

L'analyse critique de ces résultats suit (T35).

## Analyse critique de l'évaluation (T35)

### Effet des seuils

Que donneraient les règles avec un autre seuil, sur la même période et les mêmes données ? `effet_seuils.py` recalcule leur condition sur Silver, sans relancer les règles et sans rien écrire.

```bash
cd infra
docker compose exec spark spark-submit /opt/paytanja/batch/evaluation/effet_seuils.py --debut 2026-12-22T15:35:00 --fin 2026-12-22T16:20:00
docker compose exec spark spark-submit /opt/paytanja/batch/tests/test_effet_seuils.py   # 2 tests, OK
```

Résultats du 22 déc. 2026 (période de T34, Gold du 19 déc.). **Montant anormal** (`montant > seuil × référence de la carte`), avec la référence d'origine (moyenne) et la référence actuelle (médiane, republiée le 22 déc.) :

| Seuil | Moyenne : VP / FP / FN | Moyenne : précision, rappel | Médiane : VP / FP / FN | Médiane : précision, rappel |
| --- | --- | --- | --- | --- |
| ×3 | 143 / 0 / 0 | 100 %, 100 % | 143 / **111** / 0 | 56,3 %, 100 % |
| ×5 | 143 / 0 / 0 | 100 %, 100 % | 143 / 0 / 0 | 100 %, 100 % |
| ×8 | 143 / 0 / 0 | 100 %, 100 % | 143 / 0 / 0 | 100 %, 100 % |
| **×10 (règle actuelle)** | 142 / 0 / **1** | 100 %, 99,3 % | **143 / 0 / 0** | **100 %, 100 %** |
| ×12 | 123 / 0 / 20 | 100 %, 86,0 % | 141 / 0 / 2 | 100 %, 98,6 % |
| ×15 | 67 / 0 / 76 | 100 %, 46,9 % | 92 / 0 / 51 | 100 %, 64,3 % |

**Rafale** (plus de `seuil` transactions de la carte dans la minute). « FP carte calme » : alerte sur une carte qui n'a eu aucune transaction de rafale injectée dans la minute, donc une vraie fausse alerte :

| Seuil | Alertes | VP | FP | FP carte calme | Précision | Rappel (transaction) | Rappel (incident) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 3 | 40 242 | 594 | 39 648 | 39 259 | 1,5 % | 96,7 % | 100 % (89/89) |
| 4 | 1 494 | 524 | 970 | 595 | 35,1 % | 85,3 % | 100 % |
| **5 (règle actuelle)** | 779 | 443 | 336 | 3 | 56,9 % | 72,1 % | 100 % |
| 6 | 644 | 357 | 287 | 0 | 55,4 % | 58,1 % | 100 % |
| 7 | 515 | 274 | 241 | 0 | 53,2 % | 44,6 % | 100 % |

Avec la médiane, la référence est environ 10 % plus basse : toute la colonne se décale. Le seuil ×10 reste au milieu du vide entre paiements honnêtes (×3,26 au plus) et fraudes (×11,81 au moins).

Validation : au seuil ×10 avec la moyenne (Gold utilisé pendant la collecte), la simulation retrouve exactement le résultat réel (142 VP, 0 FP, 1 FN). Pour la rafale, c'est une approximation : la vraie règle compte dans des fenêtres d'une minute qui avancent de 10 s, la simulation dans la minute qui finit à chaque transaction. Au seuil 5, elle donne 779 alertes contre 697 en réel, même ordre de grandeur.

### Analyse critique

1. **Le meilleur compromis est « montant anormal »** (précision 100 %, rappel 99,3 %) : les fraudes générées valent 12 à 20 fois la moyenne de base de la carte, les achats honnêtes au plus 3 fois (2,95 au maximum mesuré), et le seuil ×10 tombe dans ce vide.
2. **Sa seule erreur vient de Gold, pas du seuil** : deux fraudes jamais signalées (les règles ne tournaient pas) ont gonflé la moyenne de la carte de 11 %, et la fraude suivante (×9,95) est passée. Une fraude manquée rend la règle moins sensible pour la suivante. **Corrigé** : Gold utilise maintenant la médiane (voir « Médiane au lieu de moyenne »).
3. **Seuil ×10** : avec la médiane, ×3 donne déjà 111 fausses alertes, et en réalité un achat exceptionnel légitime (un téléviseur à 8 fois le montant habituel) ou une carte à très faible montant habituel en donnerait d'autres, que le générateur ne crée jamais. À ×15, le rappel tombe à 64 %. ×10 garde une marge des deux côtés.
4. **Rafale : 100 % des 89 rafales détectées, mais 58,7 % de précision par transaction.** L'alerte porte sur la dernière transaction de la fenêtre, donc aussi sur les paiements honnêtes qui suivent la rafale (285 des 288 faux positifs). La règle voit bien l'incident, mais désigne parfois la mauvaise transaction : une alerte par carte et par incident corrigerait ce point (à voir avec Achraf).
5. **Le seuil de 5 est juste au-dessus du trafic honnête** (3 paiements par minute et par carte en moyenne, 4 au plus avec 15 s minimum entre deux). À 4, il y a 595 fausses alertes sur des cartes calmes ; à 3, 39 259 ; à 5, 3 seulement. À 6 ou 7, la détection reste à 100 % sans fausse alerte, mais elle arrive plus tard dans la rafale.
6. **Faux négatifs non mesurés** : le générateur fait toujours des rafales de 7 transactions. Une rafale de 4 ou 5, juste sous le seuil, passerait inaperçue : le rappel de 100 % est optimiste.
7. **Commerçant à risque : rappel 100 %, précision 4,4 %**, soit 22 fausses alertes pour une vraie. La règle ne regarde que le lieu, et 95 % des paiements chez ces commerçants sont honnêtes. Elle est plus utile comme signal de contexte, combiné à une autre règle, que comme alerte seule.
8. **Cartes sans historique** : une carte absente de Gold ne déclenche jamais « montant anormal ». Ce faux négatif n'apparaît pas ici, car les 500 cartes sont dans Gold ; en production, une carte nouvelle serait sans protection les premiers jours.
9. **Limites de la mesure** : fraudes générées, donc plus faciles à séparer qu'en vrai ; 45 minutes seulement (143, 89 et 156 fraudes : une erreur fait varier le rappel de 0,7 point) ; un seul Gold ; pas encore de « voyage impossible ».
10. **La méthode compte autant que les règles** : sur toute la journée du 19, le rappel de « montant anormal » tombait à 64 %, parce que les règles ne tournaient qu'une partie du temps. Une évaluation honnête ne porte que sur la période où les règles fonctionnaient, et mesure la rafale par incident.

## Choix justifiés (tables et Bronze)

- **Bronze fidèle.** Aucune colonne obligatoire et `timestamp` gardé en texte : une ligne incomplète ou une date illisible est conservée. Si une règle de nettoyage est fausse, Silver se recalcule depuis Bronze.
- **Partitions.** Bronze est rangé par jour d'arrivée (écriture en continu). Silver et les indicateurs sont rangés par `jour` de la transaction (UTC) : le DAG remplace la partition du jour, ce qui le rend idempotent.
- **`silver.rejets`.** Les lignes invalides restent consultables et permettent de calculer le taux de rejet du contrôle qualité. `jour` y est le jour traité par le DAG, car la date de la ligne peut être illisible.
- **`NOT NULL` dans Gold seulement.** Une écriture incomplète échoue au lieu de publier un Gold faux. Dans Silver, c'est le contrôle qualité qui vérifie et explique l'erreur.
- **`montant_total` en `decimal(18,2)`.** Une somme de `double` dépend de l'ordre d'addition et peut changer au dernier chiffre entre deux relances.
- **20 fichiers de métadonnées gardés pour Bronze.** L'ingestion crée une version de la table à chaque micro-batch.

Limite : `creer_tables.py` ne modifie pas une table existante. Pour changer une colonne, faire un `ALTER TABLE` et mettre à jour `tables.sql`.
