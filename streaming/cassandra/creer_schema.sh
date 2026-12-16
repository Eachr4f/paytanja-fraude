#!/usr/bin/env bash
# Crée le keyspace `paytanja` et la table `transactions_par_carte` (streaming/cassandra/schema.cql).
# Idempotent : relancer le script ne change rien. Les données existantes ne sont pas touchées.
# Prérequis : conteneur cassandra-1 sain (docker compose up -d cassandra-1, ou --profile kafka).
set -euo pipefail

CONTENEUR="${CONTENEUR:-cassandra-1}"
SCHEMA="$(cd "$(dirname "$0")" && pwd)/schema.cql"

# 60 s au lieu de 10 : sur un disque lent, créer la table peut dépasser le délai par défaut.
docker exec -i "$CONTENEUR" cqlsh --request-timeout=60 < "$SCHEMA"

# Contrôle : réplication dc_tanger = 1 et ordre de clustering ts DESC, tx_id ASC.
cql() { docker exec "$CONTENEUR" cqlsh --request-timeout=60 -e "$1"; }
cql "DESCRIBE KEYSPACE paytanja" | grep -q "'dc_tanger': '1'" \
  || { echo "ERREUR : le keyspace paytanja n'a pas la réplication dc_tanger = 1" >&2; exit 1; }
cql "DESCRIBE TABLE paytanja.transactions_par_carte" | tr -d '\n ' | grep -q "CLUSTERINGORDERBY(tsDESC,tx_idASC)" \
  || { echo "ERREUR : ordre de clustering inattendu (attendu : ts DESC, tx_id ASC)" >&2; exit 1; }
echo "Schéma conforme."
