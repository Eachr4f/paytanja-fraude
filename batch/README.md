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

## Fichiers qui seront ajoutés

La requête d'évaluation, ainsi que, dans ce README, les sections « Résultats de l'évaluation » (tableau par règle) et « Limites ».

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
docker compose exec spark spark-submit /opt/paytanja/batch/tests/test_silver_vers_gold.py              # 10 tests, OK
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
| Transactions signalées **« montant anormal » exclues** | Une fraude de 50 000 MAD gonflerait la moyenne, et la fraude suivante passerait sous le seuil |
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

`gold.moyenne_carte`, calculée au 19 décembre : **500 cartes**, moyennes de 105,68 à 583,60 MAD (334,20 en moyenne), de 214 à 250 transactions par carte. Les 39 transactions signalées « montant anormal » sont exclues.

**Le premier vrai Gold remplace le faux.** Vérifié avec la vraie règle d'Achraf (`regle_montant.py`), lancée **sans `GOLD_CSV`** sur des topics de test (supprimés ensuite, pour ne pas polluer Bronze ni Cassandra). Pour une carte de moyenne 533,83 MAD, le seuil est de 5 338,34 :

| Transaction | Montant | Attendu | Obtenu |
| --- | --- | --- | --- |
| carte connue | 5 343,34 | alerte | alerte |
| carte connue | 5 338,34 (égalité) | pas d'alerte | pas d'alerte |
| carte connue | 4 804,51 | pas d'alerte | pas d'alerte |
| carte absente de Gold | 99 999 | pas d'alerte | pas d'alerte |

**Le contrôle qualité protège Gold.** Avec la démonstration de T27 (1er décembre) : `controle_qualite` en échec, `silver_vers_gold` en **`upstream_failed`** (non lancée). Les snapshots des deux tables Gold sont restés les mêmes, et aucune ligne du 1er décembre n'y est apparue.

## Choix justifiés (tables et Bronze)

- **Bronze fidèle.** Aucune colonne obligatoire et `timestamp` gardé en texte : une ligne incomplète ou une date illisible est conservée. Si une règle de nettoyage est fausse, Silver se recalcule depuis Bronze.
- **Partitions.** Bronze est rangé par jour d'arrivée (écriture en continu). Silver et les indicateurs sont rangés par `jour` de la transaction (UTC) : le DAG remplace la partition du jour, ce qui le rend idempotent.
- **`silver.rejets`.** Les lignes invalides restent consultables et permettent de calculer le taux de rejet du contrôle qualité. `jour` y est le jour traité par le DAG, car la date de la ligne peut être illisible.
- **`NOT NULL` dans Gold seulement.** Une écriture incomplète échoue au lieu de publier un Gold faux. Dans Silver, c'est le contrôle qualité qui vérifie et explique l'erreur.
- **`montant_total` en `decimal(18,2)`.** Une somme de `double` dépend de l'ordre d'addition et peut changer au dernier chiffre entre deux relances.
- **20 fichiers de métadonnées gardés pour Bronze.** L'ingestion crée une version de la table à chaque micro-batch.

Limite : `creer_tables.py` ne modifie pas une table existante. Pour changer une colonne, faire un `ALTER TABLE` et mettre à jour `tables.sql`.
