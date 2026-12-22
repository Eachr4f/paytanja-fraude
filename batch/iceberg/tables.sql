-- Tables Iceberg du projet (T13) : Bronze, Silver, Gold. Catalogue : lakehouse (infra/conf/spark/).
-- Exécuté par creer_tables.py. Idempotent : IF NOT EXISTS ne touche pas aux tables existantes.
-- Le point-virgule sépare les instructions.

CREATE NAMESPACE IF NOT EXISTS lakehouse.bronze;
CREATE NAMESPACE IF NOT EXISTS lakehouse.silver;
CREATE NAMESPACE IF NOT EXISTS lakehouse.gold;

-- ===== BRONZE : données telles que reçues, plus ingested_at (heure d'arrivée) =====
-- Aucune contrainte NOT NULL : une ligne incomplète doit être gardée, Silver la triera.

-- contrats/transaction.md. timestamp reste en texte : le typage se fait en Silver.
CREATE TABLE IF NOT EXISTS lakehouse.bronze.transactions (
  tx_id           string,
  carte_id        string,
  montant         double,
  ville           string,
  commercant_id   string,
  timestamp       string,
  fraude_injectee string,
  ingested_at     timestamp
) USING iceberg
PARTITIONED BY (days(ingested_at))
TBLPROPERTIES (
  -- Un micro-batch toutes les 10 s crée une version à chaque fois : garder 20 fichiers de métadonnées.
  'write.metadata.delete-after-commit.enabled' = 'true',
  'write.metadata.previous-versions-max' = '20'
);

-- contrats/alerte.md. Une ligne par (tx_id, regle). timestamp_alerte est converti à l'ingestion.
CREATE TABLE IF NOT EXISTS lakehouse.bronze.alertes (
  tx_id            string,
  regle            string,
  score            double,
  timestamp_alerte timestamp,
  ingested_at      timestamp
) USING iceberg
PARTITIONED BY (days(ingested_at))
TBLPROPERTIES (
  'write.metadata.delete-after-commit.enabled' = 'true',
  'write.metadata.previous-versions-max' = '20'
);

-- ===== SILVER : données typées, dédoublonnées, valides =====
-- Partition jour : le DAG remplace la partition du jour traité (idempotence).

-- jour = date UTC de timestamp. fraude_injectee est gardé pour l'évaluation uniquement.
CREATE TABLE IF NOT EXISTS lakehouse.silver.transactions (
  tx_id           string,
  carte_id        string,
  montant         double,
  ville           string,
  commercant_id   string,
  timestamp       timestamp,
  fraude_injectee string,
  ingested_at     timestamp,
  jour            date
) USING iceberg
PARTITIONED BY (jour);

-- Lignes de Bronze refusées par Silver, avec la raison. jour = jour traité par le DAG
-- (timestamp peut être illisible, il reste donc en texte).
CREATE TABLE IF NOT EXISTS lakehouse.silver.rejets (
  tx_id           string,
  carte_id        string,
  montant         double,
  ville           string,
  commercant_id   string,
  timestamp       string,
  fraude_injectee string,
  ingested_at     timestamp,
  raison          string,
  jour            date
) USING iceberg
PARTITIONED BY (jour);

-- ===== GOLD : résultats prêts à lire =====
-- NOT NULL : une écriture incomplète échoue au lieu de publier un Gold faux.

-- Indicateurs du service des risques : une ligne par jour et par ville.
-- montant_total en decimal : une somme de double peut varier au dernier chiffre d'une relance à l'autre.
CREATE TABLE IF NOT EXISTS lakehouse.gold.kpi_jour_ville (
  jour                         date          NOT NULL,
  ville                        string        NOT NULL,
  nb_transactions              bigint        NOT NULL,
  montant_total                decimal(18,2) NOT NULL,
  nb_alertes_montant_anormal   bigint        NOT NULL,
  nb_alertes_rafale            bigint        NOT NULL,
  nb_alertes_commercant_risque bigint        NOT NULL,
  nb_alertes_voyage_impossible bigint        NOT NULL
) USING iceberg
PARTITIONED BY (jour);

-- contrats/gold_moyenne_carte.md : une ligne par carte, remplacée entièrement chaque nuit.
CREATE TABLE IF NOT EXISTS lakehouse.gold.moyenne_carte (
  carte_id        string NOT NULL,
  moyenne_montant double NOT NULL,
  nb_transactions bigint NOT NULL,
  date_calcul     date   NOT NULL
) USING iceberg;

-- Évaluation des règles (T34) : une ligne par règle et par période évaluée.
-- precision, rappel : null quand le dénominateur vaut 0 (aucune alerte, aucune fraude).
-- nb_incidents, incidents_detectes, rappel_incident : rafale seulement (rappel par incident).
CREATE TABLE IF NOT EXISTS lakehouse.gold.evaluation (
  debut              timestamp NOT NULL,
  fin                timestamp NOT NULL,
  regle              string    NOT NULL,
  nb_alertes         bigint    NOT NULL,
  vrais_positifs     bigint    NOT NULL,
  faux_positifs      bigint    NOT NULL,
  faux_negatifs      bigint    NOT NULL,
  precision          double,
  rappel             double,
  precision_large    double,
  nb_incidents       bigint,
  incidents_detectes bigint,
  rappel_incident    double,
  calcule_le         timestamp NOT NULL
) USING iceberg;
