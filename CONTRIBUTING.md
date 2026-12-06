# Règles de contribution

Ce document s'applique aux deux membres du binôme. Il garantit que vous travaillez de la même façon et que l'intégration reste simple.

## 1. Principe de travail

- **Chaque membre est propriétaire de ses dossiers** (voir le tableau ci-dessous). Il y travaille librement.
- Les dossiers partagés (`contrats/`, `infra/`, `docs/`, fichiers racine) se modifient par petites pull requests, relues par l'autre membre.
- On ne pousse **jamais** directement sur `main`.

| Dossier | Propriétaire | Relecture par |
| --- | --- | --- |
| `streaming/` | Achraf (Member 1) | Soulaiman |
| `batch/`, `dashboard/` | Soulaiman (Member 2) | Achraf |
| `contrats/` | Les deux | L'autre membre, **obligatoire** |
| `infra/` | Les deux | L'autre membre |
| `docs/`, fichiers racine | Les deux | L'autre membre |

## 2. Branches

`main` contient toujours un état stable et présentable. Elle est protégée : modification uniquement par pull request.

| Type | Format | Exemple |
| --- | --- | --- |
| Fonctionnalité | `feature/<zone>-<sujet>` | `feature/streaming-regle-rafale` |
| Correction | `fix/<zone>-<sujet>` | `fix/batch-doublons-bronze` |
| Documentation | `docs/<sujet>` | `docs/readme-batch` |
| Infrastructure | `infra/<sujet>` | `infra/compose-commun` |

- `<zone>` : `streaming`, `batch`, `dashboard`, `infra`, `contrats` ou `docs`.
- Noms en minuscules, mots séparés par des tirets, sans accent.
- Une branche = une fonctionnalité = une tâche de `PROJECT_STATUS.md`.
- Branches courtes : à fusionner dans les jours qui suivent, puis à supprimer.

## 3. Commits

Format (Conventional Commits, en français) :

```
<type>(<zone>): <description courte à l'impératif>
```

| Type | Usage |
| --- | --- |
| `feat` | Nouvelle fonctionnalité |
| `fix` | Correction |
| `docs` | Documentation seule |
| `test` | Ajout ou modification de tests |
| `refactor` | Réécriture sans changement de comportement |
| `chore` | Maintenance, configuration |

Exemples : `feat(streaming): ajouter la règle rafale`, `fix(batch): éviter les doublons dans bronze`, `docs: compléter le README de batch`.

Règles : description de 72 caractères au maximum, pas de point final, un commit par fonctionnalité (critère noté dans l'évaluation).

## 4. Pull requests

1. Se mettre à jour : `git switch main && git pull`, puis `git switch <branche> && git rebase main`.
2. Pousser la branche et ouvrir la pull request avec le modèle fourni.
3. L'autre membre relit : une approbation est nécessaire avant la fusion.
4. Fusion en **squash merge** : cela donne un seul commit par fonctionnalité sur `main`. Le titre de la pull request devient le message du commit, il doit donc respecter la convention.
5. Supprimer la branche fusionnée.
6. Mettre à jour le statut de la tâche dans `PROJECT_STATUS.md`.

## 5. Contrats d'interface

Les fichiers de `contrats/` définissent ce que l'un produit et ce que l'autre consomme. Ils sont figés au jour 0. Toute modification :

- passe par une pull request qui l'indique clairement ;
- est approuvée par **les deux** membres ;
- est annoncée à l'autre avant la fusion.

## 6. Nommage

- **Dossiers et fichiers** : minuscules, `snake_case`, sans accent ni espace (`regle_rafale`, pas `Règle Rafale`).
- **Documentation** : en français. **Fichiers racine standard** : noms conventionnels (`README.md`, `CONTRIBUTING.md`, `PROJECT_STATUS.md`).
- **Topics Kafka** : minuscules, au pluriel (`transactions`, `alertes`).
- **Tables et colonnes** : minuscules, `snake_case` (`bronze.transactions`, `carte_id`).
- **Couches Iceberg** : `bronze`, `silver`, `gold`.
- Les noms de champs partagés sont ceux de `contrats/`. On ne les renomme pas dans un seul dossier.

## 7. Ce qu'on ne versionne jamais

Secrets (`.env`), checkpoints Spark, entrepôt Iceberg, volumes Docker, données générées. Voir `.gitignore`. Un fichier `.env.example`, sans valeur sensible, documentera les variables nécessaires.

## 8. Documentation

- Chaque dossier principal a son `README.md`. Si le rôle ou les fichiers d'un dossier changent, son README est mis à jour **dans la même pull request**.
- Le README racine ne répète pas le détail des parties : il renvoie vers elles.
- Les choix techniques sont justifiés dans le README de la partie concernée (c'est un critère de la grille).
- Les limites et ce qui ne marche pas sont documentés : l'analyse critique est valorisée.

## 9. Usage d'assistants IA

Toute utilisation est déclarée dans `docs/declaration_ia.md` (exigence de l'énoncé), par la personne concernée.

## 10. Licence

Aucune licence n'est définie pour le moment. Le dépôt contient donc par défaut tous les droits réservés. À décider ensemble : voir la section « Licence » du README racine.
