# dashboard/ : tableau de bord temps réel (bonus, Soulaiman)

## Rôle dans le projet

Afficher les alertes au moment où elles sont émises. Bonus du projet (jusqu'à +1) et support principal de la démonstration en soutenance. Tant que les deux règles obligatoires ne sont pas stables, ce dossier reste vide.

## Responsabilités

- Afficher les alertes en continu (compteurs par règle, évolution dans le temps, dernières alertes).
- Permettre de consulter les 20 dernières transactions d'une carte (lues dans Cassandra).
- Rester **cohérent après redémarrage** : une alerte réémise ne doit pas être comptée deux fois.
- Ne jamais afficher de numéro de carte en clair si la pseudonymisation est active.

## Sous-dossiers prévus

Aucun. L'outil est **à confirmer** (Streamlit est prévu dans le cahier de Soulaiman ; Grafana et Superset sont aussi acceptés par l'énoncé).

## Fichiers qui seront ajoutés

L'application du tableau de bord, la liste de ses dépendances, et un jeu d'alertes de remplacement pour travailler avant que les vraies règles existent. Ce README sera complété par les captures d'écran et les instructions de lancement.

## Conventions

- Le tableau de bord lit le topic `alertes` avec un groupe de consommateurs qui lui est propre, distinct de celui de l'ingestion Bronze.
- Il ne modifie jamais les données ; il est en lecture seule.
- Il respecte les contrats de `contrats/`.

## Interactions

| Avec | Nature |
| --- | --- |
| `streaming/` | Consomme le topic `alertes` et la table Cassandra |
| `batch/` | Optionnel : indicateurs de la veille |
| `contrats/` | Format des alertes et des transactions |
| `infra/` | Accès à Kafka et à Cassandra |
