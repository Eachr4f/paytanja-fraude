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

## Fichiers qui seront ajoutés

- `docker-compose.yml` (créé en T04, à la racine de `infra/` : Kafka et Cassandra ; Soulaiman y ajoute Spark, Iceberg et Airflow en T05) ;
- un exemple de fichier de variables d'environnement, sans valeur sensible ;
- les instructions de démarrage dans ce README, à compléter quand le Compose existera (tâche T44).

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
