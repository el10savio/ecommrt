#!/usr/bin/env bash
set -euo pipefail

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

log()  { echo -e "${GREEN}[setup]${NC} $*"; }
warn() { echo -e "${YELLOW}[setup]${NC} $*"; }
die()  { echo -e "${RED}[setup] ERROR:${NC} $*" >&2; exit 1; }

wait_healthy() {
  local name="$1"
  local retries="${2:-30}"
  local i=0
  log "Waiting for $name to be healthy..."
  until [ "$(docker inspect --format='{{.State.Health.Status}}' "$name" 2>/dev/null)" = "healthy" ]; do
    i=$((i + 1))
    [ "$i" -ge "$retries" ] && die "$name did not become healthy after ${retries}s"
    sleep 1
  done
  log "$name is healthy."
}

log "Building app image..."
docker build -t ecommrt_server . --quiet

log "Starting Postgres, Kafka, ClickHouse..."
docker-compose up -d postgres kafka clickhouse

wait_healthy ecommrt_postgres 60
wait_healthy ecommrt_kafka    90
wait_healthy ecommrt_clickhouse 60

log "Creating Kafka topic: orders.ingest..."
docker exec ecommrt_kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create --if-not-exists \
  --topic orders.ingest \
  --partitions 3 \
  --replication-factor 1

log "Applying Postgres schema..."
docker exec -i ecommrt_postgres psql -U user -d ecommrt < db/schema.sql

log "Backfilling reference tables..."
bash db/backfill.sh

log "Starting Prometheus and Grafana..."
docker-compose up -d prometheus grafana

log "Starting Debezium..."
docker-compose up -d debezium

wait_healthy ecommrt_debezium 120

log "Registering Debezium connector..."
response=$(curl -s -o /dev/null -w "%{http_code}" \
  -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @config/debezium/connector.json)

if [ "$response" = "201" ]; then
  log "Connector registered (HTTP 201)."
elif [ "$response" = "409" ]; then
  warn "Connector already exists (HTTP 409), skipping."
else
  die "Unexpected response from Debezium: HTTP $response"
fi

log "Starting Kafka UI..."
docker-compose up -d kafka-ui

log "Starting producer and consumer..."
docker-compose up -d producer consumer

echo ""
log "All services are up. Endpoints:"
echo "  Kafka UI   → http://localhost:8081"
echo "  Debezium   → http://localhost:8083/connectors/orders-connector/status"
echo "  Prometheus → http://localhost:9090"
echo "  Grafana    → http://localhost:3000  (admin / admin)"
echo "  Producer metrics → http://localhost:2112/metrics"
