# dashboard/ : tableau de bord temps réel (T36, bonus, Soulaiman)

## Rôle dans le projet

Afficher les alertes au moment où elles sont émises. Bonus du projet (jusqu'à +1) et support
principal de la démonstration en soutenance.

![Tableau de bord, période « Tout », carte 9fc7b0180c6c97bc choisie](docs/capture.png)

## Responsabilités, et comment elles sont tenues

| Responsabilité | Comment |
| --- | --- |
| Afficher les alertes en continu (compteurs par règle, évolution dans le temps, dernières alertes) | Bande d'indicateurs, barres par intervalle et tableau des 20 dernières, rafraîchis toutes les 2 s |
| Consulter les 20 dernières transactions d'une carte | Panneau « Carte », lu dans Cassandra |
| Rester cohérent après redémarrage : une alerte réémise n'est pas comptée deux fois | Dédoublonnage sur `(tx_id, regle)` ; vérifié (mêmes compteurs après redémarrage) |
| Ne jamais afficher de numéro de carte en clair | Seul le `carte_id` pseudonymisé du contrat (HMAC, 16 hex) existe dans les topics et dans Cassandra |

## Conventions

- Lecture seule partout : aucun topic, aucune table, aucun checkpoint n'est écrit.
- Les topics sont lus sans groupe partagé avec l'ingestion Bronze ni offset enregistré (voir
  « Choix justifiés »).
- Les formats suivent `contrats/` (messages `transactions` et `alertes`).

## Interactions

| Avec | Nature |
| --- | --- |
| `streaming/` | Lit les topics `alertes` et `transactions` et la table Cassandra `transactions_par_carte` |
| `batch/` | Lit `gold.evaluation` (T34) et `gold.kpi_jour_ville` (T28) |
| `contrats/` | Format des alertes et des transactions |
| `infra/` | Service `dashboard` du Compose commun (profil `dashboard`) |

## Lancer

```powershell
cd infra
docker compose up -d broker1 broker2 broker3 cassandra-1      # si ce n'est pas déjà fait
docker compose --profile dashboard up -d dashboard
```

Puis ouvrir **http://localhost:8501**. Deux paramètres d'adresse pratiques pour la démonstration :

- `http://localhost:8501/?periode=Tout` : période choisie d'avance (`15 min`, `1 h`, `24 h`, `Tout`) ;
- `http://localhost:8501/?carte=9fc7b0180c6c97bc` : panneau carte ouvert sur cette carte.

Le port n'est ouvert que sur la machine (`127.0.0.1:8501`). Le dossier `dashboard/` est monté
dans le conteneur : une modification de `app.py` s'affiche sans reconstruire l'image.

## La question de l'écran

« Une fraude est-elle en cours maintenant, et sur quelle carte ? »

| Zone | Ce qu'elle montre | Source |
| --- | --- | --- |
| En-tête | État du flux (`En direct · N tx/s`, `Flux arrêté`, `Kafka injoignable`), heure UTC | topics Kafka |
| Bande d'indicateurs | Alertes de la dernière minute (référence : moyenne des 15 minutes d'avant), alertes par règle sur la période (part en %), latence médiane des 5 dernières minutes (objectif 5 s) | topics `alertes` et `transactions` |
| Alertes par intervalle | Barres empilées, une couleur par règle, pas adapté à la période | topic `alertes` |
| 20 dernières alertes | Heure, règle, transaction, carte, montant, ville, commerçant, latence ; un clic ouvre la carte | topics `alertes` et `transactions` |
| Carte | 20 dernières transactions de la carte, et les règles qui ont signalé chacune | Cassandra `paytanja.transactions_par_carte` |
| Qualité des règles | VP, FP, FN, précision, rappel (et rappel par incident pour la rafale) de la dernière évaluation | Iceberg `gold.evaluation` (T34) |
| Par ville | Transactions, volume et alertes du dernier jour publié | Iceberg `gold.kpi_jour_ville` (T28) |

`fraude_injectee` n'est jamais affiché ni utilisé : l'écran ne voit que ce que voient les règles.
La qualité affichée vient de `gold.evaluation`, calculée une fois par T34.

## Choix justifiés

- **Streamlit** (décidé en T06) : une seule langue (Python) avec le reste du projet, lecture
  directe de Kafka, Cassandra et Iceberg, rafraîchissement partiel de l'écran toutes les 2 s
  (`st.fragment`) sans recharger la page.
- **Un lecteur Kafka à lui, qui ne vole rien à Bronze** : chaque topic est lu par `assign` de toutes
  les partitions depuis le début, sans enregistrer d'offset (`enable.auto.commit=False`). Les
  ingestions Bronze et les règles gardent leurs propres positions ; lancer ou arrêter le tableau de
  bord ne les touche pas. Au démarrage il relit tout le topic (quelques secondes pour 7 000 alertes).
- **Dédoublonnage sur `(tx_id, regle)`** : le topic `alertes` est « au moins une fois » (contrat).
  Une alerte réémise après un redémarrage de Spark n'est comptée qu'une fois, la première est gardée.
- **Lecture du topic `transactions` en plus** : une alerte ne porte pas `carte_id` (contrat). La
  jointure sur `tx_id` donne la carte, le montant, la ville, le commerçant, et la **latence**
  (heure de l'alerte − heure de la transaction). Les transactions sont gardées en mémoire dans un
  tampon borné (50 000) ; les alertes sont lues d'abord, pour que leurs transactions soient
  retrouvées même si elles sont anciennes.
- **Iceberg sans Spark** : `pyiceberg` lit la dernière version des tables (`StaticTable` sur le
  fichier de métadonnées pointé par `version-hint.text`), en lecture seule sur le volume partagé.
  Pas de session Spark à démarrer, pas de mémoire en plus ; lu au plus une fois par minute.
- **Cassandra** : la requête prévue par Achraf en T30 (`WHERE carte_id = ? LIMIT 20`), préparée,
  cohérence `ONE`.
- **Thème sombre figé**, tokens du skill de design, quatre couleurs de règle dans un ordre fixe
  (palette catégorielle validée sur le fond sombre). Aucune règle n'est en rouge : le jaune chaud est
  réservé à ce qui demande une action (latence au-dessus de 5 s, flux arrêté).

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

Quand le tableau de bord lit `alertes_demo`, une pastille l'indique dans l'en-tête.

## Fichiers

| Fichier | Rôle |
| --- | --- |
| `app.py` | La page Streamlit |
| `magasin.py` | Logique pure : dédoublonnage, jointure alerte ↔ transaction, comptes par période, latence |
| `sources.py` | Lecture Kafka (deux fils), Cassandra, Iceberg |
| `fausses_alertes.py` | Fausses alertes vers `alertes_demo` |
| `tests/test_magasin.py` | 11 tests unitaires de `magasin.py` |
| `Dockerfile`, `requirements.txt`, `.streamlit/config.toml` | Image et thème |

Tests : `docker exec dashboard python -m unittest discover -s tests -v`

## Vérifications du 23 déc. 2026

| Vérification | Résultat |
| --- | --- |
| Tests unitaires | 11 sur 11 |
| Totaux contre un comptage indépendant du topic `alertes` | 6 570 alertes distinctes (montant 212, rafale 997, commerçant 5 361) : mêmes chiffres à l'écran, période « Tout » |
| Redémarrage du conteneur | Mêmes compteurs (6 570) après relecture du topic |
| Jointure alerte ↔ transaction | Carte, montant, ville et latence remplis ; latences de 0,7 à 1,75 s (objectif 5 s) |
| Panneau carte | 20 transactions lues dans Cassandra, la plus récente d'abord ; la transaction de 4 725,90 MAD marquée « Montant » |
| Iceberg | `gold.evaluation` (12 lignes), `gold.kpi_jour_ville` (dernier jour 19/12/2026) lus sans Spark |
| Fausses alertes | 31 alertes en 20 s dans `alertes_demo`, les 4 règles présentes ; refus pour `alertes` ; topic `alertes` inchangé (6 570) |
| Largeurs | 1440 px, 1024 px (bande sur 2 lignes), 390 px (téléphone, tuiles 2 par ligne) |

## Limites

- Tout est en mémoire et relu au démarrage : adapté aux volumes du projet (quelques milliers
  d'alertes), pas à des mois d'historique. L'historique long est dans Iceberg (Bronze, Gold).
- Une alerte dont la transaction est sortie du tampon (plus de 50 000 transactions plus loin)
  reste comptée, mais sans carte ni latence.
- La latence affichée mesure Kafka → règle → Kafka, plus la lecture du tableau de bord ; elle
  dépend aussi des horloges des conteneurs (toutes sur la même machine ici).
- La règle « voyage impossible » n'émet pas encore d'alertes : sa colonne reste à 0.
