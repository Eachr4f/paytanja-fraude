#!/usr/bin/env bash
# Crée les topics `transactions` et `alertes` (contrats/transaction.md, contrats/alerte.md).
# Idempotent : relancer le script ne change rien si les topics existent déjà.
# Prérequis : docker compose --profile kafka up -d (conteneur broker1 sain).
set -euo pipefail

BROKER="${BROKER:-broker1}"              # conteneur utilisé pour lancer la commande
BOOTSTRAP="${BOOTSTRAP:-broker1:9092}"   # adresse interne du cluster
PARTITIONS=6
REPLICATION=3
MIN_ISR=2

# MSYS_NO_PATHCONV : sans lui, Git Bash (Windows) transforme /opt/... en chemin Windows.
kt() { MSYS_NO_PATHCONV=1 docker exec "$BROKER" /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" "$@"; }

for topic in transactions alertes; do
  kt --create --if-not-exists --topic "$topic" \
     --partitions "$PARTITIONS" --replication-factor "$REPLICATION" \
     --config "min.insync.replicas=$MIN_ISR"
done

# Contrôle : 6 partitions et réplication 3 pour chaque topic.
for topic in transactions alertes; do
  desc="$(kt --describe --topic "$topic")"
  echo "$desc" | head -1
  echo "$desc" | grep -q "PartitionCount: $PARTITIONS" || { echo "ERREUR : $topic n'a pas $PARTITIONS partitions" >&2; exit 1; }
  echo "$desc" | grep -q "ReplicationFactor: $REPLICATION" || { echo "ERREUR : $topic n'a pas la réplication $REPLICATION" >&2; exit 1; }
  echo "$desc" | grep -q "min.insync.replicas=$MIN_ISR" || { echo "ERREUR : $topic n'a pas min.insync.replicas=$MIN_ISR" >&2; exit 1; }
done
echo "Topics conformes."
