-- Keyspace et table des 20 dernières transactions d'une carte (T30, cahier A6).
-- Modèle construit à partir de la requête :
--   SELECT * FROM paytanja.transactions_par_carte WHERE carte_id = ? LIMIT 20;
-- Un seul nœud (8 Go) : facteur de réplication 1 dans le datacenter dc_tanger.

CREATE KEYSPACE IF NOT EXISTS paytanja
  WITH replication = {'class': 'NetworkTopologyStrategy', 'dc_tanger': 1};

-- Partition = une carte ; lignes triées de la plus récente à la plus ancienne.
-- tx_id dans la clé : deux transactions d'une carte peuvent avoir la même milliseconde.
CREATE TABLE IF NOT EXISTS paytanja.transactions_par_carte (
  carte_id      text,
  ts            timestamp,
  tx_id         text,
  montant       decimal,
  ville         text,
  commercant_id text,
  PRIMARY KEY ((carte_id), ts, tx_id)
) WITH CLUSTERING ORDER BY (ts DESC, tx_id ASC);
