# Contrat : table Gold « moyenne par carte »

Table Iceberg qui donne, pour chaque carte, son montant habituel (la médiane de ses montants). Elle est lue par la règle « montant anormal » : c'est le seul lien entre la partie batch et la partie temps réel.

- **Table** : `gold.moyenne_carte` (catalogue Iceberg du projet ; le nom du catalogue, par exemple `lakehouse`, est confirmé en T06 et ne change pas ce contrat)
- **Format** : Iceberg 1.12, non partitionnée (une ligne par carte, environ 500 lignes)
- **Producteur** : `batch/jobs/` (étape Silver → Gold du DAG Airflow quotidien)
- **Consommateurs** : règle « montant anormal » (`streaming/spark/`) ; en option le tableau de bord

## Champs

| Champ | Type | Obligatoire | Description |
| --- | --- | --- | --- |
| `carte_id` | string | oui | Pseudonyme de la carte, **identique** à `transaction.carte_id` (16 caractères hexadécimaux). Clé unique de la table : une seule ligne par carte. |
| `moyenne_montant` | double | oui | Montant habituel de la carte, en MAD : la **médiane** des montants des transactions retenues (nom de colonne gardé depuis la première version, décision du 22 déc. 2026). Strictement positif, jamais nul. |
| `nb_transactions` | bigint | oui | Nombre de transactions ayant servi au calcul (au moins 1). Informatif : la règle de base ne l'utilise pas, mais il sert à l'analyse critique (moyennes calculées sur trop peu de transactions). |
| `date_calcul` | date | oui | Date logique du DAG (`{{ ds }}`) qui a produit la table. Identique sur toutes les lignes d'une même version. |

## Règle de détection qui utilise cette table

Une transaction déclenche l'alerte `montant_anormal` si et seulement si :

1. sa carte a une ligne dans `gold.moyenne_carte`, **et**
2. `transaction.montant > 10 × moyenne_montant` (inégalité **stricte**).

**Carte sans moyenne connue** (absente de la table, ou table vide ou absente) : **aucune alerte**. La jointure se fait donc en `left join` et une moyenne `null` ne déclenche rien. Ce choix crée des faux négatifs sur les cartes nouvelles : il est documenté dans l'analyse critique.

Exemples avec `moyenne_montant = 300.0` :

| `montant` | Alerte ? | Pourquoi |
| --- | --- | --- |
| 2 900.0 | non | 2 900 ≤ 3 000 |
| 3 000.0 | non | égalité : le seuil est strict |
| 3 000.01 | oui | 3 000.01 > 3 000 |
| 4 500.0 | oui | 4 500 > 3 000 |

## Mode de calcul (information, géré par la partie batch)

Le format ci-dessus est le contrat. Le mode de calcul est décrit ici pour information ; il peut être affiné dans le README de `batch/` sans changer le format.

- **Source** : Silver, transactions valides uniquement.
- **Fenêtre** : les 30 derniers jours jusqu'à `date_calcul` inclus.
- **Statistique** : la médiane, pas la moyenne. Une fraude qui n'a pas été signalée (règles arrêtées, alerte perdue) reste dans l'historique : elle gonfle une moyenne (une fraude à 15 fois sur 30 paiements : environ +50 %) mais ne déplace presque pas une médiane. Constat de l'évaluation T34 : une fraude manquée à cause d'une moyenne gonflée par deux fraudes non signalées.
- **Exclusion** : les transactions ayant déclenché une alerte `montant_anormal` sont exclues, pour qu'une fraude ne gonfle pas le montant habituel de la carte.
- **Interdit** : utiliser `fraude_injectee`, que ce soit pour filtrer ou pour calculer (règle d'or du projet).

## Mise à jour et lecture

- **Fréquence** : une fois par jour, par le DAG Airflow, après un contrôle qualité réussi. Si le contrôle échoue, la table garde la version de la veille.
- **Écriture atomique** : la table est remplacée **entièrement en une seule opération** (`INSERT OVERWRITE`). Grâce aux snapshots Iceberg, un lecteur voit soit l'ancienne version complète, soit la nouvelle, jamais une table à moitié écrite.
- **Lecture côté streaming** : la règle **relit la table à chaque micro-batch** (dans `foreachBatch`), sinon Spark ne la lit qu'une fois au démarrage et ignore les mises à jour quotidiennes. La table est petite : un `broadcast` est adapté.

```python
gold = spark.table('lakehouse.gold.moyenne_carte')   # relu à chaque micro-batch
alertes = (batch_df
  .join(F.broadcast(gold.select('carte_id', 'moyenne_montant')), 'carte_id', 'left')
  .where(F.col('montant') > 10 * F.col('moyenne_montant')))
```

## Jeu de remplacement (avant le premier vrai Gold)

Tant que le premier Gold n'est pas publié (jalon du 20 décembre), la partie temps réel utilise un faux Gold :

- fichier `streaming/reference/gold_moyenne_carte_factice.csv`, avec **exactement les mêmes colonnes** ;
- au format **CSV**, car les fichiers `*.parquet` sont exclus par le `.gitignore` ;
- les `carte_id` doivent être produits par **la même fonction de pseudonymisation** que le producteur, avec le même secret, sinon aucune jointure ne réussira.

## Garanties

- `carte_id` unique : aucune carte en double.
- Aucune valeur nulle ; `moyenne_montant > 0` ; `nb_transactions >= 1`.
- Une seule `date_calcul` par version de la table.
- Aucune donnée de carte en clair.
