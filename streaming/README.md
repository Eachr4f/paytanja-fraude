# streaming/ : partie temps réel (Achraf, Member 1)

## Rôle dans le projet

Cette partie transforme le flux de paiements en alertes de fraude. Elle va de la génération des transactions jusqu'à l'émission d'une alerte, avec pour objectif **moins de 5 secondes** après la transaction, et sert les 20 dernières transactions d'une carte.

## Responsabilités

Points de la grille couverts : ingestion Kafka (2), règles en streaming (4), Cassandra et cohérence (2).

1. **Ingestion** : topic `transactions` (6 partitions, réplication 3, clé `carte_id`), producteur fiable (`acks=all`, idempotence), au moins 20 transactions par seconde, 500 cartes, 6 villes avec coordonnées, 100 commerçants, fraudes injectées avec `fraude_injectee`.
2. **Détection en continu**, en event time avec watermark :
   - *montant anormal* (obligatoire) : montant supérieur à 10 fois la moyenne de la carte, par jointure avec la table Gold ;
   - *rafale* (obligatoire) : plus de 5 transactions de la même carte en 1 minute ;
   - *commerçant à risque* et *voyage impossible* (bonus).
3. **Alertes** publiées dans le topic `alertes` : identifiant de transaction, règle, score entre 0 et 1.
4. **Service** : table Cassandra des 20 dernières transactions d'une carte, modélisée à partir de cette requête.
5. **Mesures** : latence des alertes, test de redémarrage sans perte ni doublon.
6. **Bonus** : pseudonymisation de `carte_id` et note loi 09-08 ; Flink SQL optionnel.

Points à justifier dans ce README : partitions, clé, watermark, réplication et niveaux de cohérence (production et TP), méthode de prise en compte de la mise à jour quotidienne de Gold (relancer le traitement après le batch, ou relire la table à chaque micro-batch), ce qui ne marche pas.

## Sous-dossiers prévus

| Dossier | Contenu prévu |
| --- | --- |
| `producteur/` | Générateur de transactions et de fraudes injectées |
| `kafka/` | Création et description des topics |
| `spark/` | Lecture du flux, règles, publication des alertes, écriture vers Cassandra |
| `cassandra/` | Définition du keyspace (`dc_tanger`, facteur 1) et de la table |
| `reference/` | Villes avec coordonnées, liste des commerçants surveillés ; jeu de remplacement de Gold pour travailler sans attendre Soulaiman |
| `tests/` | Cas limites des règles |

## Fichiers

Présents : `producteur/` (générateur, pseudonymisation, envoi), `kafka/creer_topics.sh`, `spark/lecture.py`, `spark/regle_montant.py`, `spark/regle_rafale.py`, `spark/regle_commercant.py`, `spark/publication.py`, `spark/ecriture_cassandra.py`, `cassandra/schema.cql`, `cassandra/creer_schema.sh`, `reference/villes.csv`, `reference/commercants_surveilles.csv`, `reference/generer_gold_factice.py`. Un fichier par responsabilité (producteur, lecture, une règle par fichier, publication, script de topics, définition de la table Cassandra, mesure de latence), plus, à la fin de ce README, les sections « Choix justifiés », « Résultats de latence » et « Limites ».

## Mise à jour du 21 décembre 2026 : le vrai Gold est publié

Le DAG quotidien remplit maintenant `lakehouse.gold.moyenne_carte` (T28) : 500 cartes, calculées sur les 30 derniers jours de Silver, chaque nuit après le contrôle qualité. **Lancer `regle_montant.py` sans `GOLD_CSV`** : la règle lit la vraie table. Le faux Gold en CSV ne sert plus qu'aux tests sans Airflow. Les commandes de ce README ont été mises à jour, et la règle affiche au démarrage le Gold qu'elle utilise (`Gold utilisé : table ...` ou `ATTENTION : faux Gold utilisé`).

Vérifié le 21 décembre avec `regle_montant.py` sur des topics de test : alerte au-dessus de 10 × la moyenne, aucune à l'égalité ni pour une carte absente de Gold. Détails dans [`batch/README.md`](../batch/README.md#silver--gold-t28).

## Mise à jour du 16 décembre 2026 : à faire une fois après le `git pull`

La configuration de Kafka a changé dans `infra/docker-compose.yml`. **Sans les étapes ci-dessous, le producteur n'a plus de topic où écrire.**

| Changement | Raison |
| --- | --- |
| Kafka enregistre ses données dans son volume (`KAFKA_LOG_DIRS`) | Il écrivait dans `/tmp/kafka-logs` : recréer les conteneurs effaçait tous les topics et messages |
| Plus de création automatique des topics | Un topic oublié était créé avec 1 partition et 1 copie au lieu de 6 et 3 |
| Délais d'élection du contrôleur allongés | Sur un disque lent, les 3 brokers n'arrivaient pas à élire un leader et le producteur restait bloqué |
| `creer_topics.sh` fonctionne dans Git Bash (Windows) | Git Bash transformait `/opt/...` en chemin Windows |
| `creer_schema.sh` attend jusqu'à 60 s | Délai dépassé sur un disque lent |

Arrêter d'abord les jobs Spark en cours (Ctrl+C), puis :

```bash
cd infra
# 1. Arrêter le producteur
docker compose --profile producteur stop producteur
# 2. Recréer les brokers (les messages Kafka actuels sont effacés, une dernière fois)
docker compose --profile kafka --profile spark up -d --wait
# 3. Créer les topics : doit afficher « Topics conformes. »
bash ../streaming/kafka/creer_topics.sh
# 4. Supprimer les anciens checkpoints : ils pointent vers des messages qui n'existent plus
docker compose exec spark sh -c "rm -rf /opt/paytanja-data/checkpoints/montant /opt/paytanja-data/checkpoints/rafale /opt/paytanja-data/checkpoints/cassandra"
# 5. Relancer le producteur, puis les jobs Spark
docker compose --profile producteur up -d producteur
```

Sous Windows, dans PowerShell, remplacer `bash` par `& "C:\Program Files\Git\bin\bash.exe"` à l'étape 3 (`bash` seul y lance WSL).

Ensuite, `docker compose down` puis `up` conserve les topics et les messages ; `down -v` efface tout, y compris Cassandra et l'entrepôt Iceberg : il faut alors relancer `creer_topics.sh` et `creer_schema.sh`.

Si le producteur affiche en boucle `Coordinator load in progress`, Kafka n'a pas de leader, même si Docker affiche `healthy`. Vérifier avec la commande suivante, puis faire `docker restart broker3` :

```bash
docker exec broker1 /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server broker1:9092 describe --status
```

## Conventions

- Règles de détection : **ne jamais lire `fraude_injectee`**.
- Un dossier de checkpoint distinct par requête Spark, jamais partagé ni versionné.
- Un fichier par règle, nommé d'après la règle (`regle_rafale`, `regle_montant`...).
- Respecter les contrats de `contrats/` pour les noms de champs.
- Un commit par fonctionnalité (`feat(streaming): ...`).

## Interactions

| Avec | Nature |
| --- | --- |
| `batch/` (Soulaiman) | **Consomme** la table Gold « moyenne par carte ». **Fournit** les topics `transactions` et `alertes` que l'ingestion Bronze lit |
| `dashboard/` | Fournit le topic `alertes` et la table Cassandra |
| `contrats/` | Rédige les contrats de messages, consomme celui de Gold |
| `infra/` | Utilise Kafka, Cassandra et Spark |

Tant que Gold n'existe pas, utiliser un jeu de remplacement dans `reference/`, au format défini par le contrat.

## Choix justifiés

### Event time et watermark

Les règles raisonnent sur l'heure de la transaction (`event_time`, tirée de `timestamp`) et non sur l'heure d'arrivée dans Spark : une transaction peut arriver en retard (réseau, redémarrage).

Le watermark est d'**1 minute**. À 30 s, Spark libérerait l'état plus tôt mais rejetterait plus de transactions tardives. À 5 min, il tolérerait plus de retard mais garderait plus d'état en mémoire. Les données étant générées localement, les retards attendus sont faibles : 1 minute est un compromis raisonnable.

Le watermark n'agit que sur les traitements à état (fenêtre de la règle rafale) : la lecture seule ne rejette aucune ligne.

### Vérifier la lecture

```bash
cd infra
docker compose --profile kafka --profile spark --profile producteur up -d
docker compose exec spark spark-submit /opt/paytanja/streaming/spark/lecture.py
```

### Règle « montant anormal »

Alerte si `montant > 10 × moyenne_montant` (strict), par jointure du flux avec `lakehouse.gold.moyenne_carte` (contrat `gold_moyenne_carte.md`).

- **Mise à jour quotidienne du Gold :** la table est relue dans `foreachBatch`, à chaque micro-batch. Lue hors de cette fonction, elle ne le serait qu'au démarrage. Aucun redémarrage n'est donc nécessaire après le batch.
- **Carte sans moyenne, table vide ou absente :** aucune alerte. Les cartes nouvelles sont des faux négatifs.
- **Watermark :** la règle est sans état, il ne change pas son résultat. Il est appliqué en amont pour la règle rafale.

### Faux Gold (seulement pour tester sans Airflow)

**Depuis le 21 décembre, le vrai Gold existe : ne pas utiliser le faux Gold pour les résultats, l'évaluation ni la démonstration.** Il reste utile pour tester la règle sur une machine où le DAG n'a jamais tourné.

Il reprend la moyenne de base de chaque carte du générateur. Il dépend du secret et n'est pas versionné.

Depuis `infra/`. La première commande fonctionne telle quelle dans PowerShell et dans bash ; dans Git Bash (Windows), la précéder de `MSYS_NO_PATHCONV=1`. Docker Compose lit le secret dans `infra/.env`, Python n'est pas nécessaire sur la machine.

```bash
docker compose --profile producteur run --rm -v "${PWD}/../streaming:/work" producteur python /work/reference/generer_gold_factice.py
docker compose exec -e GOLD_CSV=/opt/paytanja/streaming/reference/gold_moyenne_carte_factice.csv \
  spark spark-submit /opt/paytanja/streaming/spark/regle_montant.py
```

Sans `GOLD_CSV` (cas normal), le job lit la vraie table Gold. **Au démarrage, la règle affiche le Gold utilisé** :

```text
Gold utilisé : table lakehouse.gold.moyenne_carte, 500 cartes, calculée le 2026-12-19     ← normal
ATTENTION : faux Gold utilisé (GOLD_CSV=...), 500 cartes                                ← test seulement
```

### Règle « rafale »

Alerte si une carte fait plus de 5 transactions en 1 minute : fenêtre de 1 minute, pas de 10 s, sur `event_time`.

- **Mode de sortie `update`.** En `append`, Spark n'émet une fenêtre qu'après sa fermeture plus le watermark, soit 1 à 2 minutes : hors objectif de 5 s. En `update`, l'alerte part dès que le compteur dépasse 5.
- **Fenêtres glissantes.** Avec des fenêtres fixes d'1 minute, une rafale à cheval sur deux fenêtres (3 transactions à 14:03:50, 3 à 14:04:10) passerait inaperçue. Le pas de 10 s la détecte, mais une même transaction figure alors dans plusieurs fenêtres : les alertes sont dédupliquées sur `(tx_id, regle)` dans chaque micro-batch. Entre deux micro-batches (et après un redémarrage), la déduplication est faite par les consommateurs.
- **Watermark.** Il libère l'état des fenêtres anciennes et rejette les transactions plus en retard que 1 minute.

Limites connues :
- Spark n'émet qu'une ligne par fenêtre et par micro-batch : si la 6e et la 7e transaction arrivent dans le même lot, seule la 7e est alertée.
- Une fois le seuil franchi, **toute** transaction de la carte qui arrive dans la même fenêtre est alertée, y compris une transaction honnête de cette carte, que le générateur étiquette `aucune`. Au niveau de la transaction, la précision de la règle est donc abaissée par construction, et le rappel n'est pas de 100 % (les premières transactions d'une rafale ne sont pas alertées). L'évaluation se fait par incident : une rafale est détectée si l'une de ses transactions déclenche une alerte.
- Une rafale de 5 transactions ou moins n'est pas détectée.
- Une fenêtre est semi-ouverte : 6 transactions réparties sur exactement 60 s ne sont dans aucune fenêtre commune.
- `transformWithState` (alerte transaction par transaction) n'est pas utilisé : facultatif, non nécessaire à la règle de base.

### Publication des alertes

Chaque règle publie ses alertes dans le topic `alertes` (`spark/publication.py`) : clé = `tx_id`, valeur = JSON `tx_id, regle, score, timestamp_alerte` (contrat `alerte.md`). L'écriture se fait dans `foreachBatch`, avec `acks=all` et le déclencheur de 1 s.

- **Au moins une fois.** Si le job est tué pendant un micro-batch, Spark le rejoue au redémarrage et certaines alertes sont réémises. Le puits Kafka ne les déduplique pas : les consommateurs (ingestion Bronze, tableau de bord, évaluation) dédupliquent sur `(tx_id, regle)`.
- **Un checkpoint par règle** (`checkpoints/montant`, `checkpoints/rafale`) : jamais partagé ni versionné. Un checkpoint conserve les positions de lecture : après un arrêt, la relance rattrape le retard et publie les alertes correspondantes, avec une latence apparente élevée. Pour une mesure de latence, repartir de checkpoints vides.
- **Deux processus Spark** (un par règle), lancés dans deux terminaux :

```bash
cd infra
docker compose exec spark spark-submit /opt/paytanja/streaming/spark/regle_montant.py   # lit le vrai Gold
docker compose exec spark spark-submit /opt/paytanja/streaming/spark/regle_rafale.py
```

Lire les alertes : `docker exec broker1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker1:9092 --topic alertes --property print.key=true`.

### Règle « commerçant à risque » (bonus)

Alerte pour toute transaction chez un commerçant de `reference/commercants_surveilles.csv` (colonne `commercant_id`).

- **Sans état, sans fenêtre** : une jointure en `broadcast` avec la liste, dans le même `foreachBatch` que la règle « montant anormal » (même processus Spark, même checkpoint, deux règles publiées en un seul envoi).
- **Liste relue à chaque micro-batch** : modifier le CSV prend effet au micro-batch suivant, sans redémarrage. Les doublons et les espaces du fichier sont ignorés (sinon une transaction aurait deux alertes).
- **Données injectées** : le générateur lit la même liste (copiée dans l'image du producteur : après une modification, reconstruire l'image du producteur pour que les fraudes injectées suivent) et injecte, environ toutes les 20 s, une transaction de montant normal chez un commerçant surveillé, étiquetée `commercant_risque`. Les commerçants étant tirés au hasard parmi 100, les transactions honnêtes passent aussi chez les 5 surveillés (étiquette `aucune`), soit environ 5 % du trafic.
- **Score : 1.0**, comme le prévoit `contrats/alerte.md`. Un score plus faible (par exemple 0,5) refléterait mieux la limite ci-dessous, mais demanderait de modifier le contrat.

Limite : la règle alerte sur **toutes** les transactions de ces commerçants, y compris celles de clients honnêtes. Sa précision est donc limitée par nature, et très basse tant que le trafic honnête passe par ces commerçants.

### Cassandra : les 20 dernières transactions d'une carte

Modèle construit à partir de la requête `SELECT * FROM paytanja.transactions_par_carte WHERE carte_id = ? LIMIT 20` (`cassandra/schema.cql`).

- **Clé de partition `carte_id`** : toutes les transactions d'une carte sont dans la même partition, donc sur le même nœud. **Clustering `ts DESC, tx_id ASC`** : la partition est déjà triée de la plus récente à la plus ancienne, la requête lit les 20 premières lignes sans tri.
- **`tx_id` dans la clé** : deux transactions d'une même carte peuvent avoir la même milliseconde ; sans lui, la seconde écraserait la première.
- **Écriture idempotente.** Un `INSERT` Cassandra est un upsert : un micro-batch rejoué après un redémarrage réécrit les mêmes lignes sans doublon.
- **Pilote Python et non connecteur Spark.** Le connecteur `spark-cassandra-connector` n'existe pas pour Spark 4 (voir `infra/README.md`). Le job `ecriture_cassandra.py` ramène le micro-batch (quelques dizaines de lignes) sur le driver et l'écrit avec `cassandra-driver` (requêtes préparées, niveau de cohérence `ONE`). Un échec d'écriture arrête le job ; le checkpoint (`checkpoints/cassandra`) rejoue le micro-batch au redémarrage.
- **Montant et date.** Le `montant` (double dans le contrat) est converti en `decimal` à 2 décimales ; `ts` (heure de la transaction) est envoyé en millisecondes pour ne pas dépendre du fuseau horaire.
- **Lignes rejetées.** Une transaction sans `carte_id`, `tx_id` ou date lisible ne peut pas être écrite (clé nulle) : elle est comptée et signalée sur la sortie d'erreur.

```bash
bash streaming/cassandra/creer_schema.sh        # une fois, Cassandra démarrée
cd infra
docker compose exec spark spark-submit /opt/paytanja/streaming/spark/ecriture_cassandra.py
docker exec cassandra-1 cqlsh -e "SELECT * FROM paytanja.transactions_par_carte WHERE carte_id = '<pseudonyme>' LIMIT 20"
```

Limite : la partition d'une carte grandit sans limite. En production, on la bornerait (TTL ou clé de partition par mois). Ce n'est pas bloquant pour le projet.
