# infra/ : environnement commun

## Rôle dans le projet

Ce dossier regroupe tout ce qui fait tourner le projet sur une machine : les services (Kafka, Cassandra, Spark, Airflow), leur configuration et les scripts d'orchestration. L'énoncé exige une installation reproductible « en une commande ».

## Responsabilités

- Fournir un environnement identique aux deux membres.
- Respecter la contrainte d'une **machine de 8 Go** : cluster Kafka de 3 brokers (profil `kafka`), un seul nœud Cassandra.
- Documenter comment démarrer, arrêter et réinitialiser l'environnement.
- Ne contenir **aucun secret** : seuls des exemples de variables sont versionnés.

## Sous-dossiers prévus

| Dossier | Contenu prévu |
| --- | --- |
| `conf/` | Configuration partagée (par exemple celle de Spark et du catalogue Iceberg) |
| `scripts/` | Scripts d'orchestration : démarrage, initialisation, démonstration, test de redémarrage |

## Fichiers

| Fichier | Rôle | Tâche |
| --- | --- | --- |
| `docker-compose.yml` | Kafka (3 brokers), Cassandra (1 nœud), Spark, Airflow | T04, T05 |
| `spark/Dockerfile` | Image Spark 4.1.4 (Java 21) + Iceberg 1.12.0 + connecteur Kafka + pilote Cassandra | T05, T30 |
| `airflow/Dockerfile` | Image Airflow 3.4.0 + Java 21 + PySpark 4.1.4 + mêmes jars | T05 |
| `conf/spark/spark-defaults.conf` | Configuration Spark commune : catalogue Iceberg `lakehouse`, 6 partitions de shuffle | T05 |
| `conf/spark/log4j2.properties` | Journaux Spark réduits aux avertissements | T05 |
| `scripts/verifier_spark.py` | Vérification de l'infrastructure (Iceberg, Kafka) | T05 |
| `.env.example` | Variables d'environnement sans valeur sensible (secret de pseudonymisation) | T12 |

Reste à ajouter : l'installation en une commande (T44).

## Conventions

- Un seul Compose commun, aligné sur la stack du cours (Spark 4.1, Iceberg 1.12).
- Les noms de services restent stables : les autres dossiers s'y réfèrent.
- Toute modification d'`infra/` se fait par une petite pull request relue par l'autre membre.
- Les limites de mémoire sont réglées pour tenir sur 8 Go ; indiquer ici les services à ne **pas** lancer en même temps.

## Interactions

| Avec | Nature |
| --- | --- |
| `streaming/` | Fournit Kafka, Cassandra, Spark |
| `batch/` | Fournit Spark, Iceberg, Airflow |
| `dashboard/` | Fournit l'accès à Kafka et Cassandra |
| `docs/` | Le README d'infra alimente la section « installation » du rapport |

## Démarrage (T04 : Kafka et Cassandra)

```bash
cd infra
docker compose --profile kafka up -d      # 3 brokers Kafka + Cassandra
docker compose up -d cassandra-1          # Cassandra seule
docker compose ps                         # tous les services doivent être « healthy »
docker compose --profile kafka down       # arrêt (les données restent)
docker compose --profile kafka down -v    # arrêt et remise à zéro des volumes
```

| Service | Accès depuis les conteneurs | Accès depuis la machine |
| --- | --- | --- |
| broker1, broker2, broker3 | `broker1:9092`, `broker2:9092`, `broker3:9092` | `localhost:29092`, `29093`, `29094` |
| cassandra-1 | `cassandra-1:9042` | `localhost:9042` |

Datacenter Cassandra : `dc_tanger` (facteur de réplication 1, un seul nœud). Les tags d'images se changent avec `KAFKA_IMAGE` et `CASSANDRA_IMAGE`.

## Variables d'environnement

Le secret de pseudonymisation de `carte_id` n'est jamais versionné.

```bash
cp infra/.env.example infra/.env
sed -i "s/^PAYTANJA_SECRET=.*/PAYTANJA_SECRET=$(openssl rand -hex 32)/" infra/.env
```

Garder le **même** secret tant que des données existent : un secret différent donne d'autres pseudonymes (même carte, autre identifiant). Après un changement de secret, repartir de zéro (`docker compose --profile kafka down -v`, nettoyage des checkpoints).
## Spark, Iceberg et Airflow (T05)

### Démarrage

```bash
cd infra
docker compose --profile spark --profile airflow build             # première fois (environ 10 min)
docker compose --profile kafka --profile spark up -d               # temps réel : Kafka + Cassandra + Spark
docker compose --profile airflow up -d                             # batch : Airflow (http://localhost:8080)
docker compose --profile kafka --profile spark --profile airflow down   # tout arrêter (données conservées)
```

### Lancer un job Spark

Le conteneur `spark` reste allumé sans rien faire ; on y lance les jobs en mode local. Le dépôt est monté dans `/opt/paytanja` : un fichier modifié sur la machine est visible tout de suite.

```bash
docker compose exec spark spark-submit /opt/paytanja/streaming/spark/<job>.py
docker compose exec spark spark-sql -e "SHOW NAMESPACES"            # requêtes SQL sur Iceberg
```

Dans Airflow, une tâche lance `spark-submit` de la même façon, dans le conteneur `airflow` (opérateur `BashOperator`). Les DAG sont lus dans `batch/dags/`.

| Service | Accès depuis les conteneurs | Accès depuis la machine |
| --- | --- | --- |
| spark | — (`docker compose exec spark ...`) | Interface du job en cours : `http://localhost:4040` |
| airflow | — | `http://localhost:8080` (pas de connexion : développement local uniquement) |

### Ce que contiennent les images

| | Image `spark` | Image `airflow` |
| --- | --- | --- |
| Base | `apache/spark:4.1.4-java21-python3` (Python 3.10) | `apache/airflow:3.4.0-python3.12` (Debian 13) |
| Java | 21 | 21 (Debian 13 ne fournit plus Java 17 ; Spark 4.1 accepte 17 et 21) |
| Spark | 4.1.4 | PySpark 4.1.4 |
| Paquet Python ajouté | `cassandra-driver 3.29.3` (T30) | — |
| Jars ajoutés | `iceberg-spark-runtime-4.1_2.13-1.12.0`, `spark-sql-kafka-0-10_2.13-4.1.4` et ses dépendances (`spark-token-provider-kafka`, `kafka-clients 3.9.1`, `commons-pool2 2.12.1`) | Les mêmes |

Les jars sont intégrés aux images : aucun téléchargement au lancement d'un job, donc pas besoin d'Internet pendant la démo.

### Choix (décision T06, à valider par Achraf)

- **Jobs en PySpark.**
- **Catalogue Iceberg `lakehouse` de type Hadoop**, stocké dans le volume `lakehouse-data` (`/opt/paytanja-data/warehouse`). C'est le catalogue par défaut : `gold.moyenne_carte` désigne `lakehouse.gold.moyenne_carte`. Il ne demande aucun service en plus, ce qui compte sur 8 Go. Limite : un catalogue Hadoop repose sur le renommage atomique du système de fichiers local et n'est pas fait pour plusieurs machines. En production, on prendrait un catalogue REST ou JDBC.
- **Cache du catalogue désactivé** (`cache-enabled false`). Constaté pendant les tests : avec le cache, une session Spark peut relire pendant 30 s une ancienne version d'une table. Cela aurait faussé la relecture de `gold.moyenne_carte` à chaque micro-batch.
- **Un seul volume de données** `lakehouse-data`, partagé par `spark` et `airflow`. Il contient `warehouse/` (tables Iceberg) et `checkpoints/` (un sous-dossier par requête de streaming). Les deux conteneurs tournent avec le même utilisateur (`185:0`), sinon l'un ne pourrait pas modifier les fichiers de l'autre.
- **Airflow en mode `standalone`** (SQLite, un seul conteneur), et non la version complète avec Postgres, un worker et un webserver séparés : environ 1,3 Go au lieu de plus de 3 Go.
- **Profils** `spark` et `airflow` séparés : on n'allume Airflow que pour le batch.
- **Ports liés à `127.0.0.1`** pour Spark et Airflow : inaccessibles depuis le réseau, puisque l'interface Airflow n'a pas d'écran de connexion.

### Vérifier l'installation

```bash
docker compose exec spark   spark-submit /opt/paytanja/infra/scripts/verifier_spark.py iceberg
docker compose exec airflow spark-submit /opt/paytanja/infra/scripts/verifier_spark.py iceberg
docker compose exec spark   spark-submit /opt/paytanja/infra/scripts/verifier_spark.py kafka <topic>
```

Le mode `iceberg` crée la table `lakehouse.verif.infra` et y fusionne 3 lignes avec un `MERGE`. Le relancer ne crée pas de doublon, et le lancer depuis `airflow` montre les lignes écrites par `spark` : l'entrepôt est partagé.

Résultats du 8 déc. 2026 (Docker Desktop, Windows, 7,2 Go alloués à Docker) :

| Test | Résultat |
| --- | --- |
| Création de table Iceberg + `MERGE`, deux fois | 3 lignes, 3 `tx_id` distincts, sans doublon |
| Lecture depuis `airflow` d'une table écrite par `spark` | OK, nouveau snapshot écrit par `airflow` |
| Lecture Kafka en batch (topic temporaire, 6 partitions, réplication 3) | 5 messages lus ; les 3 messages de même clé sont dans la même partition |
| Streaming Kafka → `foreachBatch` + `MERGE` → Iceberg avec checkpoint, lancé deux fois | 5 lignes puis toujours 5 : le checkpoint et le `MERGE` empêchent les doublons |
| DAG Airflow avec une tâche `spark-submit` | Succès (DAG de test supprimé ensuite) |
| Interface Airflow depuis la machine | `http://localhost:8080`, santé « healthy » |

### Mémoire (machine de 8 Go)

Mesures `docker stats` avec tout allumé et un job Spark en cours :

| Service | Mémoire |
| --- | --- |
| cassandra-1 | 1,6 Go |
| airflow (au repos) | 1,3 Go |
| spark (un job en cours) | 0,6 Go |
| broker1, broker2, broker3 | 0,3 Go chacun |
| **Total** | **environ 4,5 Go** |

En plus : chaque job Spark supplémentaire ajoute environ 0,6 à 1 Go (driver limité à 1 Go). Avec les deux traitements en continu (règles et ingestion Bronze) et un job Airflow en même temps, on approche 6,5 Go.

- **Ne pas lancer un job Airflow lourd pendant que les deux traitements en continu tournent** sur une machine de 8 Go : arrêter l'un d'eux, ou réduire les volumes.
- **Windows :** par défaut, WSL 2 ne donne à Docker que la moitié de la RAM, soit 4 Go sur une machine de 8 Go, ce qui ne suffit pas. Ajouter dans `%UserProfile%\.wslconfig` :

  ```ini
  [wsl2]
  memory=6GB
  ```

  puis lancer `wsl --shutdown` et redémarrer Docker Desktop.

### Point d'attention pour la partie temps réel

Le connecteur Spark-Cassandra (`com.datastax.spark:spark-cassandra-connector`) n'existe sur Maven Central que jusqu'à la version 3.5.1, prévue pour Spark 3.5. Aucune version n'existe pour Spark 4. Il n'est donc pas inclus dans l'image. Décision T30 : l'écriture dans Cassandra utilise le pilote Python `cassandra-driver` (installé dans l'image Spark) dans `foreachBatch`. Tester le connecteur 3.5.1 avec Spark 4.1 aurait été possible, sans garantie.
