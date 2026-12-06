# PayTanja : détection de fraude en temps réel

Mini-projet en binôme du cours (60 % de la note), à rendre avant le **10 janvier 2027**.
Toutes les données du projet sont **générées** : PayTanja est une application de paiement fictive.

## Description générale

PayTanja veut repérer les paiements suspects au moment où ils se produisent, garder un historique fiable pour l'audit et produire chaque jour des indicateurs pour son service des risques. Le projet construit une chaîne de traitement complète : un générateur simule l'application, un flux de messages transporte les transactions, un traitement en continu détecte les fraudes, et un traitement quotidien alimente un entrepôt de données.

## Objectifs

1. Détecter les fraudes **moins de 5 secondes** après la transaction.
2. Conserver toutes les transactions dans un historique **sans doublon, même après un redémarrage**.
3. Servir rapidement les 20 dernières transactions d'une carte.
4. Produire chaque jour des indicateurs par ville et la moyenne par carte.
5. Mesurer la qualité des règles (précision et rappel) et en faire une analyse critique.

## Problématique

> Comment détecter en quelques secondes des paiements frauduleux dans un flux continu de transactions, sans perdre ni dupliquer aucune donnée, tout en alimentant un historique d'audit et des indicateurs quotidiens fiables ?

## Fonctionnalités principales prévues

| Fonctionnalité | Statut dans l'énoncé |
| --- | --- |
| Ingestion des transactions dans Kafka (topic à 6 partitions, réplication 3, clé `carte_id`, producteur fiable) | Obligatoire |
| Règle « montant anormal » : montant supérieur à 10 fois la moyenne de la carte | Obligatoire |
| Règle « rafale » : plus de 5 transactions de la même carte en 1 minute | Obligatoire |
| Alertes publiées dans un topic Kafka dédié | Obligatoire |
| Table Cassandra des 20 dernières transactions d'une carte | Obligatoire |
| Historique Bronze dans Iceberg, sans doublon après redémarrage | Obligatoire |
| Traitement quotidien Bronze → Silver → Gold avec contrôle qualité bloquant | Obligatoire |
| Précision et rappel de chaque règle, avec analyse critique | Obligatoire |
| Règle « voyage impossible » (deux villes à plus de 300 km en moins de 30 minutes) | Bonus |
| Règle « commerçant à risque » (liste de surveillance) | Bonus |
| Tableau de bord temps réel des alertes | Bonus |
| Pseudonymisation de `carte_id` et note de conformité à la loi 09-08 | Bonus |
| Règle réécrite en Flink SQL avec mesure de latence comparée | Bonus |
| Score appris avec Spark MLlib | Bonus |

Les bonus visés par le binôme sont suivis dans [PROJECT_STATUS.md](PROJECT_STATUS.md).

## Technologies et outils

Uniquement ce que fixent l'énoncé et les cahiers des charges.

| Domaine | Outil |
| --- | --- |
| Génération des données | Python (à partir du `producteur.py` du chapitre 5) |
| Flux de messages | Apache Kafka (cluster de 3 brokers) |
| Traitement en continu | Spark Structured Streaming (Spark 4.1) |
| Base de service | Apache Cassandra (un seul nœud sur une machine de 8 Go) |
| Historique et entrepôt | Apache Iceberg 1.12 (couches Bronze, Silver, Gold) |
| Orchestration du batch | Apache Airflow |
| Environnement | Docker et Docker Compose (profil `kafka`) |
| Versionnement | Git et GitHub |

Choix **à confirmer** pendant la phase 0 : langage des jobs Spark (les cahiers des charges parlent de PySpark), catalogue Iceberg de la stack du TP, outil du tableau de bord (Streamlit est prévu dans le cahier de Soulaiman). Flink et Spark MLlib ne sont concernés que si les bonus correspondants sont lancés.

## Architecture générale

```mermaid
flowchart LR
    G["Générateur Python<br/>appli PayTanja simulée"] -->|"paiements, clé = carte_id"| K[("Kafka : transactions")]
    REF[("Iceberg Gold<br/>moyenne par carte")] -.->|"table de référence"| S
    K --> S["Spark Structured Streaming"]
    S -->|alertes| KA[("Kafka : alertes")]
    S -->|"20 dernières transactions"| C[("Cassandra")]
    K --> BR["Ingestion Bronze"]
    KA --> BR
    BR --> B[("Iceberg Bronze")]
    B --> A["Airflow : job quotidien"] --> SV[("Silver")] --> GD[("Gold : KPIs + moyennes")]
    GD -.-> REF
```

Le **seul lien** entre la partie batch et la partie streaming est la table Gold « moyenne par carte », lue par la règle « montant anormal ». Les contrats d'interface sont dans [`contrats/`](contrats/README.md).

## Structure du dépôt

```
paytanja-fraude/
├── README.md               Présentation du projet (ce fichier)
├── PROJECT_STATUS.md       Suivi : phases, tâches, responsables, statuts
├── CONTRIBUTING.md         Règles de contribution, branches, commits
├── .gitignore              Fichiers exclus de Git
├── .github/                Modèle de pull request
├── contrats/               Interfaces entre les deux parties (messages, table Gold)
├── infra/                  Environnement commun : Docker Compose, configuration, scripts
│   ├── conf/               Configuration partagée (ex. Spark)
│   └── scripts/            Scripts d'orchestration (démarrage, démonstration)
├── streaming/              PARTIE TEMPS RÉEL (Achraf)
│   ├── producteur/         Générateur de transactions et de fraudes
│   ├── kafka/              Création et description des topics
│   ├── spark/              Traitement en continu : lecture, règles, publication
│   ├── cassandra/          Modèle de la table des 20 dernières transactions
│   ├── reference/          Données de référence (villes, commerçants surveillés)
│   └── tests/              Tests des règles
├── batch/                  PARTIE DONNÉES ET BATCH (Soulaiman)
│   ├── iceberg/            Définition des tables Bronze, Silver, Gold
│   ├── ingestion_bronze/   Écriture en continu de l'historique dans Bronze
│   ├── dags/               DAG Airflow quotidien
│   ├── jobs/               Étapes du DAG : Silver, contrôle qualité, Gold
│   ├── evaluation/         Précision et rappel des règles
│   └── tests/              Tests (doublons, idempotence, qualité)
├── dashboard/              Tableau de bord temps réel (bonus, Soulaiman)
└── docs/                   Documentation transverse
    ├── architecture/       Schémas
    └── rapport/            Rapport final
```

Chaque dossier principal contient un `README.md` qui détaille son rôle. Les sous-dossiers vides contiennent un `.gitkeep` pour que Git les conserve.

## Cloner le dépôt et commencer à travailler

Prérequis : Git, Docker et Docker Compose, une machine de 8 Go.

```bash
git clone git@github.com:<organisation-ou-compte>/paytanja-fraude.git
cd paytanja-fraude

# Chaque fonctionnalité sur sa propre branche
git switch -c feature/<zone>-<sujet>

# Travailler, puis committer (voir CONTRIBUTING.md)
git add <fichiers>
git commit -m "feat(<zone>): description courte"
git push -u origin feature/<zone>-<sujet>
# Ouvrir ensuite une pull request vers main
```

Avant de commencer : lire [CONTRIBUTING.md](CONTRIBUTING.md), puis le README de votre partie, puis choisir une tâche **Not Started** dans [PROJECT_STATUS.md](PROJECT_STATUS.md) et la passer en **In Progress**.

Les instructions de lancement de l'infrastructure seront ajoutées dans `infra/README.md` quand le Compose commun sera en place. L'énoncé exige une installation « en une commande » ; c'est une tâche suivie dans `PROJECT_STATUS.md`.

## Conventions de développement et de nommage

Résumé. La version complète est dans [CONTRIBUTING.md](CONTRIBUTING.md).

- **Branches** : `feature/<zone>-<sujet>`, `fix/...`, `docs/...`, `infra/...`. Jamais de push direct sur `main`.
- **Commits** : `type(zone): description`, un commit par fonctionnalité (`feat`, `fix`, `docs`, `test`, `refactor`, `chore`).
- **Pull requests** : relues par l'autre membre, fusionnées en *squash merge*.
- **Nommage** : minuscules, `snake_case`, sans accent. Topics Kafka au pluriel (`transactions`, `alertes`). Couches `bronze`, `silver`, `gold`.
- **Documentation** : en français, une par dossier principal, mise à jour dans la même pull request que le changement.
- **Règle d'or du projet** : le champ `fraude_injectee` sert **uniquement à l'évaluation**, jamais aux règles de détection.

## Équipe

| Rôle | Membre | Périmètre | Dossiers |
| --- | --- | --- | --- |
| Member 1 | **Achraf** | Temps réel : Kafka, Spark Structured Streaming, règles, Cassandra | `streaming/` |
| Member 2 | **Soulaiman** | Données et batch : Iceberg, Airflow, qualité, évaluation, tableau de bord | `batch/`, `dashboard/` |

Dossiers partagés : `contrats/`, `infra/`, `docs/` et fichiers racine. Compte GitHub : *à compléter par chacun*.

## Livrables

- Dépôt Git avec commits réguliers, README et schéma d'architecture.
- Démonstration en soutenance : lancement, injection de fraudes, alertes visibles, arrêt et redémarrage **sans perte ni doublon**.
- Rapport (dans `docs/rapport/`) et déclaration de l'usage d'assistants IA (`docs/declaration_ia.md`).

## Licence

Aucune licence n'est définie pour l'instant ; le projet est un travail de cours. Pistes à discuter : MIT (très permissive), Apache-2.0 (permissive avec protection des brevets), ou aucune licence (droits réservés, adapté à un rendu académique). Une fois choisie, ajouter un fichier `LICENSE` à la racine.
