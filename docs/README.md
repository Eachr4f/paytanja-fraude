# docs/ : documentation transverse

## Rôle dans le projet

Rassemble ce qui concerne le projet entier plutôt qu'une seule partie : schémas, rapport final, déclaration d'usage d'assistants IA et note de conformité. La documentation propre à une partie reste dans le README de cette partie.

## Responsabilités

- Fournir le rapport final (4 points sur 20 : plan, schéma d'architecture, chiffres réels, analyse critique, limites).
- Conserver les schémas d'architecture au format texte (Mermaid) et en image.
- Déclarer honnêtement l'usage d'assistants IA, comme l'exige l'énoncé.
- Héberger la note de conformité loi 09-08 si le bonus de pseudonymisation est réalisé.

## Sous-dossiers prévus

| Dossier | Contenu prévu |
| --- | --- |
| `architecture/` | Schéma d'architecture (source Mermaid et export image) |
| `rapport/` | Rapport final et ses annexes (captures, mesures) |

## Fichiers qui seront ajoutés

| Fichier | Contenu | Responsable |
| --- | --- | --- |
| `declaration_ia.md` | Déclaration d'usage d'assistants IA, une section par membre | Chacun pour sa part, Soulaiman assemble |
| `note_loi_09-08.md` | Note de conformité (bonus pseudonymisation) | Achraf |
| `rapport/` | Rapport : introduction, architecture, deux parties, évaluation, bonus, limites, conclusion | Chacun sa partie, Soulaiman assemble |

## Conventions

- Documents en français, Markdown de préférence.
- Chiffres du rapport : toujours tirés de mesures réelles, jamais estimés.
- Le schéma du README racine et celui de `architecture/` doivent rester identiques.

## Interactions

| Avec | Nature |
| --- | --- |
| `streaming/` et `batch/` | Leurs sections « Choix justifiés », « Résultats » et « Limites » alimentent le rapport |
| `infra/` | La section d'installation du rapport reprend son README |
| Racine | Le README racine renvoie vers ce dossier |
