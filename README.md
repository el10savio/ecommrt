# eCommerce Real Time CDC Pipeline

![Screenshot](/Grafana.png)

A real-time order analytics pipeline built on Change Data Capture on the Brazilian Ecommerce Dataset. Orders flow from a Go producer through Kafka into PostgreSQL, where Debezium captures every write via WAL replication and streams it into ClickHouse all visualised in Grafana.

## Architecture

```
┌─────────────┐  orders.ingest   ┌──────────────────────────────────────┐
│  Producer   │─────────────────▶│                                      │
└─────────────┘                  │               Kafka                  │
                             ┌──▶│                                      │
                             │   └──────────────┬───────────────────────┘
                             │    orders.ingest │  postgres.public.*
                             │                  │
                             │       ┌──────────┴──────────┐
                             │       │                     │
                             │       ▼                     ▼
                             │  Consumers             ClickHouse  
                             │       │                     │
                             │       ▼                     ▼
                             │  PostgreSQL              Grafana
                             │       │
                             │       ▼
                             │   Debezium
                             │       │
                             └───────┘  postgres.public.*
```

The methodology of how we take a dataset and convert it into real time is:

1. We allow for the producer to iterate over the dataset and then spawn a limited number of coroutines to send it into Kafka it keeps running until the daset is completed.
2. Kafka then distributes it to consumers, who then write it into Postgres and Debezium, the CDC.
3. The CDC then recognizes the changes in the orders table and lets ClickHouse know of the changes via Kafka again.
4. We can then query ClickHouse in real time using Grafana to get the final real-time dashboard.

## Prerequisites

- Docker Desktop (Mac or Linux)
- Docker Compose v2 (`docker compose` plugin)
- Go 1.22+
- The [Olist Brazilian E-Commerce Dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) (place the CSV files under `data/olist/` )

Required CSVs:

```
data/olist/olist_orders_dataset.csv
data/olist/olist_order_items_dataset.csv
data/olist/customers_dataset.csv
data/olist/products_dataset.csv
data/olist/sellers_dataset.csv
```

## Getting Started

Place the Olist CSV files under `data/olist/`, then run:

```bash
make setup
```

`setup.sh` builds the app image, starts all services in dependency order, applies the Postgres schema, backfills reference tables, waits for each healthcheck, and registers the Debezium connector. 

Once it completes, open Grafana at [http://localhost:3000](http://localhost:3000) and open the **eCommerce Real Time CDC Pipeline** dashboard.

## Dashboard Layout


| Row                 | Panels                                                                                |
| ------------------- | ------------------------------------------------------------------------------------- |
| Business KPIs       | Total Orders, Total Revenue, Avg Order Value, Unique Customers                        |
| Live Trends         | Orders per Minute, Revenue per Minute (pre-aggregated)                                |
| Leaderboards        | Top 10 Products by Orders, Top 10 Customers by Order Count, Top 10 Sellers by Revenue |
| Pipeline Health     | Event Throughput, Kafka Consumer Lag, Write Latency p99, Errors & Duplicate Skips     |
| Application Metrics | CPU, Memory RSS, Goroutines, all per container, all replicas                          |


Observability runs alongside the pipeline: both the producer and each consumer replica expose Go runtime and custom business metrics via OpenTelemetry to Prometheus, scraped individually per container.

## References

- [Debezium PostgreSQL Connector](https://debezium.io/documentation/reference/stable/connectors/postgresql.html)
- [Olist Brazilian E-Commerce Dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)

