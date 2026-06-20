setup:
	bash setup.sh

docker-up:
	docker-compose up -d

docker-down:
	docker-compose down

docker-clean:
	docker-compose down -v

teardown:
	docker-compose down -v --remove-orphans
	docker rmi ecommrt_server 2>/dev/null || true

docker-restart:
	docker-compose restart

server-build:
	docker build -t ecommrt_server .

producer-up: docker-up
	docker-compose up -d producer

producer-down:
	docker-compose stop producer

consumer-up: docker-up
	docker-compose up -d consumer

consumer-down:
	docker-compose stop consumer

create-topics:
	docker exec ecommrt_kafka /opt/kafka/bin/kafka-topics.sh \
	  --bootstrap-server localhost:9092 \
	  --create --if-not-exists \
	  --topic orders.ingest \
	  --partitions 3 \
	  --replication-factor 1

reset-topics:
	-docker exec ecommrt_kafka /opt/kafka/bin/kafka-topics.sh \
	  --bootstrap-server localhost:9092 \
	  --delete --topic orders.ingest
	@sleep 2
	docker exec ecommrt_kafka /opt/kafka/bin/kafka-topics.sh \
	  --bootstrap-server localhost:9092 \
	  --create --if-not-exists \
	  --topic orders.ingest \
	  --partitions 3 \
	  --replication-factor 1

schema:
	docker exec -i ecommrt_postgres psql -U user -d ecommrt < db/schema.sql

backfill:
	bash db/backfill.sh

register-connector:
	curl -X POST http://localhost:8083/connectors \
	  -H "Content-Type: application/json" \
	  -d @config/debezium/connector.json

reset-connector:
	-curl -s -X DELETE http://localhost:8083/connectors/orders-connector
	docker stop ecommrt_debezium
	docker exec ecommrt_postgres psql -U user -d ecommrt \
	  -c "SELECT pg_drop_replication_slot('debezium_slot');" 2>/dev/null || true
	docker exec ecommrt_postgres psql -U user -d ecommrt \
	  -c "DROP PUBLICATION IF EXISTS debezium_publication;"
	docker start ecommrt_debezium
	@echo "Waiting for Debezium..."
	@until curl -sf http://localhost:8083/connectors > /dev/null 2>&1; do sleep 2; done
	curl -X POST http://localhost:8083/connectors \
	  -H "Content-Type: application/json" \
	  -d @config/debezium/connector.json

db-up: schema backfill

clickhouse-init:
	docker exec -i ecommrt_clickhouse clickhouse-client --user default --password clickhouse --multiquery < clickhouse/init.sql

clickhouse-reset:
	docker exec ecommrt_clickhouse clickhouse-client --user default --password clickhouse \
	  --query "DROP DATABASE IF EXISTS ecommrt"
	docker exec -i ecommrt_clickhouse clickhouse-client --user default --password clickhouse --multiquery < clickhouse/init.sql

test:
	go test ./src/...
