# contrats/ : interfaces entre les deux parties

## Rôle dans le projet

Ce dossier décrit **ce qui circule entre la partie temps réel et la partie batch**. C'est la seule zone où les deux membres dépendent l'un de l'autre. Les contrats sont figés pendant la phase 0 (tâches T02 et T03) pour que chacun avance sans attendre.

## Responsabilités

- Définir précisément chaque message et chaque table partagée : champs, types, signification.
- Servir de référence unique : aucun dossier ne redéfinit ces champs de son côté.
- Faire respecter la règle « `fraude_injectee` sert uniquement à l'évaluation ».

## Sous-dossiers prévus

Aucun : tous les contrats sont des fichiers Markdown à plat.

## Fichiers

| Fichier | Contenu | Rédigé par | Utilisé par |
| --- | --- | --- | --- |
| `transaction.md` | Message du topic `transactions` (clé `carte_id`) | Achraf | Spark, ingestion Bronze, dashboard |
| `alerte.md` | Message du topic `alertes` : identifiant de transaction, règle, score, horodatage | Achraf | Ingestion Bronze, évaluation, dashboard |
| `gold_moyenne_carte.md` | Table Gold « moyenne par carte » | Soulaiman | Règle « montant anormal » |

Statut : `transaction.md` et `alerte.md` sont figés (T02, 6 déc. 2026, validés par Soulaiman). `gold_moyenne_carte.md` est rédigé (T03, 8 déc. 2026, Soulaiman) : il inscrit « carte sans moyenne connue : aucune alerte » et le seuil `montant > 10 × moyenne_montant` (inégalité stricte). À relire et approuver par Achraf.

Points à trancher à la phase 0, à inscrire dans les contrats :

- les champs de la transaction (au minimum : identifiant, carte, montant, ville, commerçant, horodatage, `fraude_injectee`) ;
- le type de `fraude_injectee` (une chaîne nommant la règle visée permet de calculer la précision et le rappel **par règle**, un booléen non) ;
- le format de l'horodatage et la valeur de `carte_id` (clair ou pseudonymisé, selon le bonus) ;
- le comportement de la règle pour une carte sans moyenne connue.

## Conventions

- Un fichier par contrat, nom en `snake_case`.
- Chaque contrat contient : champs, type, obligatoire ou non, description, exemple, producteur, consommateurs.
- Les noms de champs sont en minuscules `snake_case` et identiques partout (topics, tables, code).

## Interactions

| Avec | Nature |
| --- | --- |
| `streaming/` | Produit les messages, consomme la table Gold |
| `batch/` | Consomme les messages, produit la table Gold |
| `dashboard/` | Consomme le contrat d'alerte (et de transaction pour la recherche d'une carte) |

Toute modification de ce dossier exige l'approbation **des deux** membres (voir `CONTRIBUTING.md`).
