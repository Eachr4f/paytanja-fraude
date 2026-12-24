# dashboard/ : tableau de bord temps réel (T36, bonus, Soulaiman)

## Rôle dans le projet

Afficher les alertes au moment où elles sont émises. Bonus du projet (jusqu'à +1) et support
principal de la démonstration en soutenance. Lecteur visé : la personne qui supervise les paiements.

![Onglet En direct](docs/capture.png)

## Responsabilités, et comment elles sont tenues

| Responsabilité | Comment |
| --- | --- |
| Afficher les alertes en continu (compteurs par règle, évolution dans le temps, dernières alertes) | Onglet « En direct », rafraîchi toutes les 2 s |
| Consulter les 20 dernières transactions d'une carte | Onglet « Carte », lu dans Cassandra ; un clic sur une alerte l'ouvre |
| Rester cohérent après redémarrage : une alerte réémise n'est pas comptée deux fois | Dédoublonnage sur `(tx_id, regle)`, compteur « Doublons ignorés » à l'écran |
| Ne jamais afficher de numéro de carte en clair | Seul le `carte_id` pseudonymisé du contrat (HMAC) existe dans les topics et dans Cassandra |

## Conventions

- Lecture seule partout : aucun topic, aucune table, aucun checkpoint n'est écrit.
- Les topics sont lus sans groupe partagé avec l'ingestion Bronze ni offset enregistré (voir
  « Choix justifiés »).
- Les formats suivent `contrats/` (messages `transactions` et `alertes`).

## Interactions

| Avec | Nature |
| --- | --- |
| `streaming/` | Lit les topics `alertes` et `transactions` et la table Cassandra `transactions_par_carte` |
| `batch/` | Lit `gold.moyenne_carte`, `gold.kpi_jour_ville`, `gold.evaluation` et `silver.rejets` |
| `contrats/` | Format des alertes et des transactions |
| `infra/` | Service `dashboard` du Compose commun (profil `dashboard`) |

## Lancer

```powershell
cd infra
docker compose up -d broker1 broker2 broker3 cassandra-1      # si ce n'est pas déjà fait
docker compose --profile dashboard up -d dashboard
```

Puis ouvrir **http://localhost:8501**. L'onglet ouvert est dans l'adresse, ce qui permet de
préparer des liens pour la démonstration :

- `http://localhost:8501/?vue=Bilan%20journalier` : un onglet ouvert d'avance ;
- `http://localhost:8501/?vue=Carte&carte=9fc7b0180c6c97bc` : l'onglet Carte sur une carte.

Le port n'est ouvert que sur la machine (`127.0.0.1:8501`). Le dossier `dashboard/` est monté
dans le conteneur : une modification de `app.py` s'affiche sans reconstruire l'image (un changement
de `.streamlit/config.toml` demande `docker compose restart dashboard`).

## Les quatre onglets

| Onglet | Partie du projet | Ce qu'il montre | Source |
| --- | --- | --- | --- |
| En direct | Temps réel | Sur une ligne, les alertes des quatre règles du contrat sur 15 minutes (« voyage impossible » compris, à 0 tant qu'Achraf ne l'a pas livrée). Alertes par 30 s (« Prioritaires » par défaut, « Toutes » ajoute « commerçant surveillé » en gris), et à droite transactions analysées, latence médiane (objectif 5 s), doublons ignorés. Dernières alertes prioritaires, avec date, score, montant, ville, latence et carte | topics `alertes` et `transactions` |
| Carte | Temps réel et batch | Montant habituel de la carte (médiane de la couche Gold), seuil « montant anormal » (10 fois ce montant), 20 dernières transactions en barres avec le seuil, et les règles qui ont signalé chacune | Cassandra, `gold.moyenne_carte` |
| Bilan journalier | Batch | Un jour calculé par le DAG Airflow : transactions, volume, alertes prioritaires, rejets du contrôle qualité, par ville | `gold.kpi_jour_ville`, `silver.rejets` |
| Qualité des règles | Batch | Pour chaque règle : précision, rappel, fraudes détectées, fausses alertes, fraudes manquées (et rafales repérées) | `gold.evaluation` (T34) |

Chaque onglet indique sa source (« Temps réel » ou « Batch ») à droite de son titre.
`fraude_injectee` n'est jamais lu : l'écran ne voit que ce que voient les règles. La qualité
affichée vient de `gold.evaluation`, calculée une fois par T34.

## Démonstration en moins de 3 minutes

Avant : Kafka, Cassandra, Spark, les règles, l'écriture Cassandra et le producteur tournent
(`streaming/README.md`), le tableau de bord est ouvert sur « En direct ».

| Temps | Onglet | Ce qu'on montre |
| --- | --- | --- |
| 0:00 | En direct | Pastille « En direct », les compteurs montent, les barres avancent ; latence médiane sous 5 s : « Objectif 5 s : tenu » |
| 0:40 | En direct puis Carte | Clic sur une alerte « montant anormal » : la carte s'ouvre, montant habituel calculé par le batch, la barre bleue dépasse la ligne du seuil |
| 1:20 | En direct | Arrêt puis relance d'une règle Spark : l'écran continue, aucune alerte comptée deux fois (« Doublons ignorés ») |
| 2:00 | Bilan journalier | Le résultat du DAG Airflow : volume par ville, alertes du jour, 0 rejet au contrôle qualité |
| 2:30 | Qualité des règles | Précision et rappel mesurés : « montant anormal » 100 % et 99,3 % ; « commerçant surveillé » 4,4 % de précision, d'où sa place à part |

## Choix justifiés

- **Streamlit** (décidé en T06) : une seule langue (Python) avec le reste du projet, lecture
  directe de Kafka, Cassandra et Iceberg.
- **Quatre onglets, un seul exécuté** : `st.tabs` avec état (`on_change="rerun"`) ; seul l'onglet
  ouvert s'exécute, et seul « En direct » se rafraîchit toutes les 2 s (`st.fragment`), sans
  recharger la page. Les trois dates de l'écran (temps réel, bilan d'un jour, période d'évaluation)
  ne se mélangent plus.
- **Pas d'écran vide** : quand le flux tourne, « En direct » montre les 15 dernières minutes, même
  sans alerte encore. Quand le flux est arrêté et qu'aucune alerte n'est arrivée depuis 15 minutes,
  il montre les 15 minutes de la dernière activité, avec leur date dans le titre.
- **Alertes prioritaires** : les quatre règles ont chacune leur chiffre, toujours dans le même
  ordre. Le graphique (par défaut) et le tableau ne gardent que « montant anormal », « rafale » (et
  « voyage impossible » dès qu'elle émet) : « commerçant surveillé » fait 82 % des alertes pour
  4,4 % de précision mesurée et écraserait les autres barres (379 contre 76 sur 15 minutes). Le
  choix « Toutes » l'ajoute en gris au-dessus des alertes prioritaires.
- **Un lecteur Kafka à lui, qui ne vole rien à Bronze** : chaque topic est lu par `assign` de toutes
  les partitions depuis le début, sans enregistrer d'offset (`enable.auto.commit=False`). Les
  ingestions Bronze et les règles gardent leurs propres positions.
- **Dédoublonnage sur `(tx_id, regle)`** : le topic `alertes` est « au moins une fois » (contrat).
  Une alerte réémise après un redémarrage de Spark n'est comptée qu'une fois (la première est
  gardée) et s'ajoute au compteur « Doublons ignorés ».
- **Lecture du topic `transactions` en plus** : une alerte ne porte pas `carte_id` (contrat). La
  jointure sur `tx_id` donne la carte, le montant, la ville, le commerçant, et la **latence**
  (heure de l'alerte moins heure de la transaction).
- **Une seule lecture de Kafka par démarrage** : les données sont gardées en mémoire
  (`st.cache_resource`), partagées par tous les navigateurs. Un rechargement de page (F5) les
  retrouve tout de suite ; seul un redémarrage du conteneur relit les topics (environ 7 s pour
  6 570 alertes et 194 000 transactions, les compteurs d'alertes sont justes après 2 s).
- **Iceberg sans Spark** : `pyiceberg` lit la dernière version des tables (`StaticTable` sur le
  fichier de métadonnées pointé par `version-hint.text`), en lecture seule ; mis en cache 60 s.
- **Cassandra** : la requête prévue par Achraf en T30 (`WHERE carte_id = ? LIMIT 20`), préparée,
  cohérence `ONE`.
- **Score** : affiché tel que publié. Le contrat (`contrats/alerte.md`) fixe 1,0 pour les règles
  simples ; un score plus faible pour « commerçant surveillé » (0,5) demanderait de modifier le
  contrat et la règle, avec Achraf.
- **Thème** : base neutre gris et blanc cassé, un seul accent bleu, texte agrandi pour le
  vidéoprojecteur. Montant anormal en bleu, rafale en bleu marine (écart ΔE 25,6, lisible aussi
  par les daltoniens), commerçant surveillé en gris. Le seul ton chaud signale ce qui demande une
  action : latence au-dessus de 5 s, flux arrêté, Kafka injoignable. Formats français partout
  (4 725,90 ; 0,9 s).

## Fausses alertes de secours (`alertes_demo`)

Si les jobs Spark ne tournent pas pendant une présentation, `fausses_alertes.py` publie de fausses
alertes au format du contrat dans un **topic séparé**, `alertes_demo` (créé s'il manque :
6 partitions, réplication 3). Il refuse d'écrire dans `alertes` : Bronze et l'évaluation ne voient
jamais ces alertes.

```powershell
cd infra
docker exec -it dashboard python fausses_alertes.py           # Ctrl+C pour arrêter
$env:TOPIC_ALERTES = "alertes_demo"; docker compose --profile dashboard up -d dashboard
# retour au vrai topic :
Remove-Item Env:TOPIC_ALERTES; docker compose --profile dashboard up -d dashboard
```

Quand le tableau de bord lit `alertes_demo`, une pastille « Topic de démonstration » l'indique.

## Fichiers

| Fichier | Rôle |
| --- | --- |
| `app.py` | La page Streamlit (4 onglets) |
| `magasin.py` | Logique pure : dédoublonnage, jointure alerte et transaction, période affichée, comptes, latence |
| `sources.py` | Lecture Kafka (deux fils), Cassandra, Iceberg |
| `fausses_alertes.py` | Fausses alertes vers `alertes_demo` |
| `tests/test_magasin.py` | 16 tests unitaires de `magasin.py` |
| `Dockerfile`, `requirements.txt`, `.streamlit/config.toml` | Image et thème |

Tests : `docker exec dashboard python -m unittest discover -s tests -v`

## Vérifications

| Date | Vérification | Résultat |
| --- | --- | --- |
| 23 déc. | Totaux contre un comptage indépendant du topic `alertes` | 6 570 alertes distinctes (montant 212, rafale 997, commerçant 5 361), mêmes chiffres à l'écran |
| 23 déc. | Redémarrage du conteneur | Mêmes compteurs après relecture du topic |
| 23 déc. | Fausses alertes | 31 alertes en 20 s dans `alertes_demo` ; refus pour `alertes` ; topic `alertes` inchangé |
| 24 déc. | Tests unitaires | 16 sur 16 |
| 24 déc. | Onglet En direct | « 212 au total » et « 997 au total » comme le comptage indépendant ; 7 034 transactions analysées, autant que le producteur en a envoyé ; latence médiane 0,9 s |
| 24 déc. | Clic sur une alerte | L'onglet Carte s'ouvre sur la carte : montant habituel 273,05 MAD (Gold), seuil 2 730,50 MAD, la transaction de 4 725,90 MAD au-dessus du seuil et marquée « Montant anormal » |
| 24 déc. | Onglets batch | Bilan du 19/12/2026 : 36 475 transactions, 244 alertes prioritaires (41 montant, 203 rafale), 0 rejet ; qualité mesurée le 22/12 de 15:35 à 16:20 |
| 24 déc. | Rechargement de page (F5) | Les alertes sont là 3 s après le chargement, sans relecture de Kafka |
| 24 déc. | Largeurs | 1440 px, 1024 px (chiffres clés sur 2 lignes), 390 px (téléphone) |
| 24 déc. | En direct, flux réel (producteur, règles montant et rafale, écriture Cassandra) | Pastille « En direct 26,1 tx/s », titre « 15 dernières minutes » ; premières alertes en moins d'une minute ; latence médiane 1,2 à 1,6 s, « Objectif 5 s : tenu » |
| 24 déc. | Arrêt brutal de la règle rafale (`pkill`), relance 20 s plus tard sur le même checkpoint | Pendant l'arrêt, plus d'alerte rafale (trou dans le graphique), le reste continue ; à la relance, rattrapage des transactions manquées (latences de 17 à 67 s, visibles dans le tableau) ; 0 doublon : la relance n'a réémis aucune alerte déjà publiée ; totaux à l'écran égaux au comptage indépendant de Kafka |

## Limites

- Tout est en mémoire et relu au démarrage : adapté aux volumes du projet (quelques milliers
  d'alertes), pas à des mois d'historique. L'historique long est dans Iceberg (Bronze, Gold).
- Une alerte dont la transaction est sortie du tampon (plus de 50 000 transactions plus loin)
  reste comptée, mais sans carte ni latence.
- La latence affichée mesure Kafka, règle Spark puis Kafka, plus la lecture du tableau de bord ;
  elle dépend aussi des horloges des conteneurs (toutes sur la même machine ici).
- Le bilan journalier montre les jours déjà calculés par le DAG ; un jour non encore traité
  n'apparaît pas.
