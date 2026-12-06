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

## Fichiers qui seront ajoutés

Un fichier par responsabilité (producteur, lecture, une règle par fichier, publication, script de topics, définition de la table Cassandra, mesure de latence), plus, à la fin de ce README, les sections « Choix justifiés », « Résultats de latence » et « Limites ».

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
