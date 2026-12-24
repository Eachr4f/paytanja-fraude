# Suivi de l'avancement

Mis à jour par chaque membre dans la même pull request que son travail.

## Équipe

| | Membre | Périmètre |
| --- | --- | --- |
| Member 1 | Achraf | Temps réel : Kafka, Spark Structured Streaming, règles, Cassandra |
| Member 2 | Soulaiman | Données et batch : Iceberg, Airflow, qualité, évaluation, tableau de bord |

## État global

| Indicateur | Valeur |
| --- | --- |
| Phase en cours | Phase 2 : règles et batch |
| Date de rendu | 10 janvier 2027 |
| Tâches terminées | 25 sur 43 |
| Tâches bloquées | 0 |
| Dernière mise à jour | 24 décembre 2026 |

Légende des statuts : **Not Started**, **In Progress**, **Completed**, **Blocked**. Priorités : **High**, **Medium**, **Low**.

## Phases de réalisation

| Phase | Période | Objectif | Critère de fin |
| --- | --- | --- | --- |
| 0. Mise en place | 7 déc. | Dépôt, contrats figés, infrastructure vérifiée | Les deux membres démarrent l'infrastructure et un message circule |
| 1. Pipeline minimal | 7 – 13 déc. | De bout en bout, même simplifié | Producteur → Kafka → Bronze sans doublon, redémarrage testé |
| 2. Règles et batch | 14 – 20 déc. | Règles obligatoires, DAG complet | Alertes publiées ; premier Gold `moyenne par carte` disponible |
| 3. Service, mesure, évaluation | 21 – 27 déc. | Cassandra, latence, précision et rappel | Chiffres de latence, précision et rappel obtenus |
| 4. Intégration et documentation | 28 déc. – 3 janv. | Bonus, READMEs, rapport, installation reproductible | Un clone neuf fonctionne en suivant le README |
| 5. Finalisation | 4 – 10 janv. | Corrections, répétition de la démo, rendu | Dépôt rendu avant le 10 janvier |

## Tâches

Les dépendances renvoient aux identifiants de la colonne « ID ». Les tâches marquées *(bonus)* ne comptent que si elles sont démontrées et mesurées.

### Phase 0 : mise en place

| ID | Tâche | Responsable | Statut | Priorité | Dépend de |
| --- | --- | --- | --- | --- | --- |
| T01 | Créer le dépôt GitHub, inviter l'autre membre, protéger `main` | Member 2 (Soulaiman) | Completed | High | — |
| T02 | Figer le contrat des messages `transactions` et `alertes` (dont le type de `fraude_injectee`) | Member 1 (Achraf) | Completed | High | T01 |
| T03 | Figer le contrat de la table Gold « moyenne par carte » | Member 2 (Soulaiman) | Completed | High | T01 |
| T04 | Vérifier l'infrastructure Kafka (3 brokers) et Cassandra (un nœud) | Member 1 (Achraf) | Completed | High | T01 |
| T05 | Vérifier l'infrastructure Spark + Iceberg et Airflow | Member 2 (Soulaiman) | Completed | High | T01 |
| T06 | Confirmer les choix ouverts (langage des jobs Spark, catalogue Iceberg, outil du dashboard) | Member 2 (Soulaiman) | Completed | Medium | T05 |

### Phase 1 : pipeline minimal

| ID | Tâche | Responsable | Statut | Priorité | Dépend de |
| --- | --- | --- | --- | --- | --- |
| T10 | Créer les topics `transactions` (6 partitions, réplication 3) et `alertes` | Member 1 (Achraf) | Completed | High | T04 |
| T11 | Producteur fiable (`acks=all`, idempotence, au moins 20 tx/s, fraudes injectées) | Member 1 (Achraf) | Completed | High | T02, T10 |
| T12 | Pseudonymisation de `carte_id` dès le producteur *(bonus)* | Member 1 (Achraf) | Completed | Medium | T02 |
| T13 | Définir les tables Iceberg Bronze, Silver, Gold | Member 2 (Soulaiman) | Completed | High | T03, T05 |
| T14 | Ingestion Bronze des transactions sans doublon (checkpoint, `foreachBatch`, `MERGE` sur `tx_id`) | Member 2 (Soulaiman) | Completed | High | T11, T13 |
| T15 | Premier test de redémarrage de l'ingestion Bronze | Member 2 (Soulaiman) | Completed | High | T14 |

### Phase 2 : règles et batch

| ID | Tâche | Responsable | Statut | Priorité | Dépend de |
| --- | --- | --- | --- | --- | --- |
| T20 | Lecture Spark des transactions, event time, watermark | Member 1 (Achraf) | Completed | High | T11 |
| T21 | Règle « montant anormal » avec jointure sur la table Gold | Member 1 (Achraf) | Completed | High | T20, T03 |
| T22 | Règle « rafale » | Member 1 (Achraf) | Completed | High | T20 |
| T23 | Publication des alertes dans le topic `alertes` | Member 1 (Achraf) | Completed | High | T21, T22 |
| T24 | Règle « commerçant à risque » *(bonus)* | Member 1 (Achraf) | Completed | Medium | T20 |
| T25 | Ingestion des alertes dans Bronze, sans doublon | Member 2 (Soulaiman) | Completed | Medium | T13, T23 |
| T26 | DAG Airflow quotidien Bronze → Silver, idempotent | Member 2 (Soulaiman) | Completed | High | T14 |
| T27 | Contrôle qualité bloquant (échec volontaire démontré) | Member 2 (Soulaiman) | Completed | High | T26 |
| T28 | Silver → Gold : indicateurs par jour et ville, moyenne par carte ; publier un premier Gold | Member 2 (Soulaiman) | Completed | High | T27 |

### Phase 3 : service, mesure, évaluation

| ID | Tâche | Responsable | Statut | Priorité | Dépend de |
| --- | --- | --- | --- | --- | --- |
| T30 | Table Cassandra des 20 dernières transactions et son écriture | Member 1 (Achraf) | Completed | High | T20 |
| T31 | Justifier la réplication et les niveaux de cohérence (TP et production) | Member 1 (Achraf) | Not Started | Medium | T30 |
| T32 | Test de redémarrage de bout en bout (sans perte ni doublon) | Member 1 (Achraf) | Not Started | High | T23, T30, T15 |
| T33 | Mesure de la latence des alertes | Member 1 (Achraf) | Not Started | High | T23 |
| T34 | Évaluation : précision et rappel de chaque règle | Member 2 (Soulaiman) | Completed | High | T25, T28 |
| T35 | Analyse critique de l'évaluation (10 lignes) | Member 2 (Soulaiman) | Completed | Medium | T34 |
| T36 | Tableau de bord temps réel des alertes *(bonus)* | Member 2 (Soulaiman) | Completed | Medium | T23 |

### Phase 4 : intégration et documentation

| ID | Tâche | Responsable | Statut | Priorité | Dépend de |
| --- | --- | --- | --- | --- | --- |
| T40 | Règle « voyage impossible » *(bonus)* | Member 1 (Achraf) | Not Started | Medium | T30 |
| T41 | Note de conformité à la loi 09-08 *(bonus)* | Member 1 (Achraf) | Not Started | Medium | T12 |
| T42 | Compléter le README de la partie streaming (choix justifiés, limites) | Member 1 (Achraf) | Not Started | High | T33 |
| T43 | Compléter le README de la partie batch (choix justifiés, limites) | Member 2 (Soulaiman) | Not Started | High | T35 |
| T44 | Installation en une commande (Compose commun, README d'infra) | Member 2 (Soulaiman) | Not Started | High | T32 |
| T45 | Tester l'installation sur un clone neuf, sans aide | Member 1 (Achraf) | Not Started | High | T44 |
| T46 | Rédiger la partie streaming du rapport | Member 1 (Achraf) | Not Started | High | T42 |
| T47 | Rédiger la partie batch et évaluation du rapport, assembler le rapport | Member 2 (Soulaiman) | Not Started | High | T43 |
| T48 | Rassembler les déclarations d'usage d'IA | Member 2 (Soulaiman) | Not Started | Medium | — |

### Phase 5 : finalisation

| ID | Tâche | Responsable | Statut | Priorité | Dépend de |
| --- | --- | --- | --- | --- | --- |
| T50 | Écrire le scénario de démonstration (injection, alertes, redémarrage) | Member 1 (Achraf) | Not Started | High | T45 |
| T51 | Répétition générale chronométrée, deux fois | Member 2 (Soulaiman) | Not Started | High | T50 |
| T52 | Corrections finales et gel du code | Member 1 (Achraf) | Not Started | High | T51 |
| T53 | Vérifier les livrables et rendre le dépôt | Member 2 (Soulaiman) | Not Started | High | T52, T47 |
| T54 | Règle réécrite en Flink SQL avec latence comparée *(bonus, optionnel)* | Member 1 (Achraf) | Not Started | Low | T33 |
| T55 | Score appris avec Spark MLlib *(bonus, optionnel)* | Member 2 (Soulaiman) | Not Started | Low | T28 |

### Répartition

| | Member 1 (Achraf) | Member 2 (Soulaiman) |
| --- | --- | --- |
| Tâches | 22 | 21 |
| Cœur du projet (grille) | Ingestion, 2 règles, Cassandra : 8 points | Iceberg, DAG, évaluation : 6 points |
| Bonus | Pseudonymisation, commerçant à risque, voyage impossible, Flink (optionnel) | Tableau de bord, MLlib (optionnel) |
| Documentation | Sa partie + note loi 09-08 + test d'installation | Sa partie + Compose commun + assemblage du rapport |

La partie de Soulaiman compte moins de points de grille que celle d'Achraf, mais il porte l'infrastructure commune, l'assemblage du rapport et du README. Si l'équilibre n'est pas juste en pratique, rééquilibrer ensemble en phase 2.

## Jalons

| Date | Jalon |
| --- | --- |
| 7 déc. | Phase 0 terminée |
| 13 déc. | Pipeline minimal avec redémarrage testé |
| 20 déc. | Premier Gold disponible, règles obligatoires, DAG complet |
| 27 déc. | Latence, précision et rappel mesurés |
| 3 janv. | Installation reproductible, README et rapport rédigés |
| 10 janv. | Rendu |

## Difficultés et remarques

| Date | Auteur | Tâche | Description | Résolution |
| --- | --- | --- | --- | --- |
| 6 déc. 2026 | Achraf | T04 | Après `docker kill broker3`, l'écriture `acks=all` échoue environ 30 s (le broker reste dans l'ISR jusqu'à `replica.lag.time.max.ms`), puis passe. Un message en timeout peut quand même avoir été écrit (doublon observé). | Producteur T11 : idempotence et `delivery.timeout.ms` long ; Bronze dédoublonne sur `tx_id`. |
| 8 déc. 2026 | Soulaiman | T05 | L'image Airflow 3.4 est en Debian 13, qui ne fournit plus Java 17. | Java 21 dans les deux images (Spark 4.1 accepte 17 et 21). |
| 8 déc. 2026 | Soulaiman | T05 | Avec le cache du catalogue Iceberg, une session Spark relisait une ancienne version d'une table (0 ligne au lieu de 5 juste après un `MERGE`). Risque pour la relecture de `gold.moyenne_carte` à chaque micro-batch. | `spark.sql.catalog.lakehouse.cache-enabled=false` dans `infra/conf/spark/spark-defaults.conf`. |
| 21 déc. 2026 | Soulaiman | T27 | Le nettoyage de la démonstration supprimait les `tx_id` commençant par `T-dead` : 3 vraies transactions (hexadécimal aléatoire) ont été effacées de Bronze. Repéré en T28 (44 738 transactions au lieu de 44 740 le 17 déc.). | Lignes remises depuis le snapshot Iceberg d'avant la suppression ; le script supprime maintenant les 220 `tx_id` exacts du jour de démonstration et refuse un jour qui a de vraies données. Silver et Gold recalculés. |
| 22 déc. 2026 | Soulaiman | T34 | Au redémarrage, l'ingestion des alertes a rattrapé 126 alertes émises le 19 déc. en fin de soirée, jusqu'à 23:39:47 (2 montant, 19 rafale, 105 commerçant), jamais ingérées ce soir-là. `gold.kpi_jour_ville` et `gold.moyenne_carte` du 19 ne les comptent pas encore. | Bronze est complet (vérifié contre Kafka). Après T34 et T35, `silver_vers_gold` relancé pour le 19 déc. (en même temps que le passage à la médiane) : les KPI du 19 comptent maintenant 41, 203 et 1 191 alertes. |
| 22 déc. 2026 | Soulaiman | T34 → Achraf | La mesure de T34 a lancé les règles avec des checkpoints temporaires (`CHECKPOINT_DIR`, supprimés depuis). Les checkpoints habituels `montant` et `rafale` sont restés au 19 déc. : au prochain lancement normal, les règles rejoueront les 73 002 transactions du 22 déc. et réémettront des alertes (dédoublonnées dans Bronze). | À Achraf : lancer avec des checkpoints vides (comme pour la mesure de latence), ou accepter ce rattrapage. |
| 22 déc. 2026 | Soulaiman | T34 → T35 | Résultats à discuter avec Achraf : la règle rafale met son alerte sur la dernière transaction de la fenêtre, donc aussi sur les paiements honnêtes qui suivent une rafale (285 des 288 faux positifs) ; la règle commerçant a une précision de 4,4 % (tout paiement chez un commerçant surveillé). | Constats pour l'analyse critique (T35). Détails dans `batch/README.md`. |
| 8 déc. 2026 | Soulaiman | T05 → T30 | Aucun connecteur Spark-Cassandra pour Spark 4 sur Maven Central (dernière version : 3.5.1, pour Spark 3.5). | Non inclus dans l'image. À trancher par Achraf en T30 : pilote Python `cassandra-driver` dans `foreachBatch` (conseillé), ou essai du connecteur 3.5.1. |

## Décisions prises

| Date | Décision | Décidée par |
| --- | --- | --- |
| 6 déc. 2026 | `fraude_injectee` est une chaîne (`aucune`, `montant_anormal`, `rafale`, `commercant_risque`, `voyage_impossible`) ; horodatage ISO 8601 UTC avec ms et `Z` ; `carte_id` pseudonymisé (HMAC, 16 hex) ; `tx_id` = `T-` + 12 hex ; 6 villes : Tanger, Casablanca, Rabat, Marrakech, Agadir, Fes ; `alertes` avec `min.insync.replicas=2` | Achraf, validée par Soulaiman le 8 déc. 2026 (PR T02) |
| 8 déc. 2026 | Contrat Gold `moyenne_carte` : une ligne par carte (`carte_id`, `moyenne_montant`, `nb_transactions`, `date_calcul`), table remplacée en entier chaque nuit, relue à chaque micro-batch ; carte sans moyenne = aucune alerte ; seuil strict `montant > 10 × moyenne_montant` ; faux Gold en CSV | Soulaiman, à valider par Achraf (T03) |
| 8 déc. 2026 | T05/T06 : Spark 4.1.4 + Iceberg 1.12.0 + connecteur Kafka intégrés aux images ; jobs en PySpark ; catalogue Iceberg `lakehouse` de type Hadoop sur un volume partagé, catalogue par défaut, sans cache ; Airflow 3.4 en `standalone` qui lance `spark-submit` ; profils `spark` et `airflow` ; tableau de bord en Streamlit | Soulaiman, à valider par Achraf (T05, T06) |
| 22 déc. 2026 | T34 : évaluation sur une période où les règles tournaient (pas une journée), précision stricte (règle = type de fraude) et précision « large » en complément, rappel de la rafale par transaction et par incident (écart de 30 s), résultats dans `gold.evaluation`, hors DAG nocturne | Soulaiman |
| 22 déc. 2026 | T35 : effet des seuils mesuré en recalculant la condition des règles sur Silver (`effet_seuils.py`, lecture seule) ; seuils actuels (×10, 5 transactions) jugés justes ; propositions à Achraf : une alerte rafale par carte et par incident, règle commerçant en signal de contexte plutôt qu'en alerte seule | Soulaiman, propositions à discuter avec Achraf |
| 22 déc. 2026 | `gold.moyenne_carte` : `moyenne_montant` contient la médiane des montants retenus (nom de colonne et règle ×10 inchangés), contre les fraudes non signalées qui gonflaient la moyenne (constat T34) ; contrat mis à jour | Soulaiman et Achraf |
| 23 déc. 2026 | T36 : tableau de bord Streamlit dans `dashboard/`, service `dashboard` (profil `dashboard`, port `127.0.0.1:8501`) ajouté à `infra/docker-compose.yml` ; lecture des topics `alertes` et `transactions` sans offset enregistré (n'affecte ni Bronze ni les règles), dédoublonnage sur `(tx_id, regle)`, latence = heure de l'alerte − heure de la transaction ; Iceberg lu par `pyiceberg` sans Spark ; fausses alertes de secours dans un topic séparé `alertes_demo`, jamais dans `alertes`. 24 déc. : quatre onglets (En direct et Carte pour le temps réel, Bilan journalier et Qualité des règles pour le batch), les quatre règles sur une ligne, graphique et tableau limités aux alertes prioritaires (« commerçant surveillé » : précision 4,4 %), compteur « doublons ignorés », thème neutre gris et blanc avec un accent bleu | Soulaiman, service Compose à relire par Achraf |
