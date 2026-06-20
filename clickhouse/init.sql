CREATE DATABASE IF NOT EXISTS ecommrt;

-- ── orders ────────────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS ecommrt.orders_kafka
(
    order_id                    String,
    customer_id                 String,
    order_purchase_timestamp    Int64,    -- microseconds since epoch (Debezium MicroTimestamp)
    created_at                  String,   -- ISO 8601 (Debezium ZonedTimestamp for TIMESTAMPTZ)
    updated_at                  String,
    __deleted                   String,   -- "true"/"false" from ExtractNewRecordState rewrite
    __op                        String
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list           = 'kafka:9092',
    kafka_topic_list            = 'postgres.public.orders',
    kafka_group_name            = 'clickhouse_orders',
    kafka_format                = 'JSONEachRow',
    kafka_skip_broken_messages  = 10;

CREATE TABLE IF NOT EXISTS ecommrt.orders
(
    order_id                    String,
    customer_id                 String,
    order_purchase_timestamp    Nullable(DateTime),
    created_at                  DateTime,
    updated_at                  DateTime,
    _deleted                    UInt8 DEFAULT 0,
    _version                    UInt64,
    -- Wall-clock ingestion time used for TTL so historical created_at values
    -- (2016-2018 CSV data) do not trigger premature row expiry.
    _ingested_at                DateTime MATERIALIZED now()
)
ENGINE = ReplacingMergeTree(_version)
ORDER BY order_id
TTL _ingested_at + INTERVAL 2 YEAR DELETE;

CREATE MATERIALIZED VIEW IF NOT EXISTS ecommrt.orders_mv TO ecommrt.orders AS
SELECT
    order_id,
    customer_id,
    nullIf(toDateTime(intDiv(order_purchase_timestamp, 1000000)), toDateTime(0)) AS order_purchase_timestamp,
    -- Parse the actual Postgres TIMESTAMPTZ instead of using now(), so
    -- created_at reflects when the row was created in Postgres, not when
    -- ClickHouse ingested it.
    toDateTime(parseDateTime64BestEffortOrZero(created_at))                      AS created_at,
    toDateTime(parseDateTime64BestEffortOrZero(updated_at))                      AS updated_at,
    if(__op = 'd', 1, 0)                                                          AS _deleted,
    toUnixTimestamp64Milli(now64())                                               AS _version
FROM ecommrt.orders_kafka;

-- ── order_items ───────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS ecommrt.order_items_kafka
(
    order_id            String,
    order_item_id       Int32,
    product_id          String,
    seller_id           String,
    shipping_limit_date Int64,
    price               String,
    freight_value       String,
    created_at          String,
    updated_at          String,
    __deleted           String,
    __op                String
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list           = 'kafka:9092',
    kafka_topic_list            = 'postgres.public.order_items',
    kafka_group_name            = 'clickhouse_order_items',
    kafka_format                = 'JSONEachRow',
    kafka_skip_broken_messages  = 10;

CREATE TABLE IF NOT EXISTS ecommrt.order_items
(
    order_id            String,
    order_item_id       Int32,
    product_id          String,
    seller_id           String,
    shipping_limit_date Nullable(DateTime),
    price               Float64,
    freight_value       Float64,
    created_at          DateTime,
    _deleted            UInt8 DEFAULT 0,
    _version            UInt64,
    _ingested_at        DateTime MATERIALIZED now()
)
ENGINE = ReplacingMergeTree(_version)
ORDER BY (order_id, order_item_id)
TTL _ingested_at + INTERVAL 2 YEAR DELETE;

CREATE MATERIALIZED VIEW IF NOT EXISTS ecommrt.order_items_mv TO ecommrt.order_items AS
SELECT
    order_id,
    order_item_id,
    product_id,
    seller_id,
    nullIf(toDateTime(intDiv(shipping_limit_date, 1000000)), toDateTime(0)) AS shipping_limit_date,
    toFloat64OrZero(price)                                                   AS price,
    toFloat64OrZero(freight_value)                                           AS freight_value,
    toDateTime(parseDateTime64BestEffortOrZero(created_at))                  AS created_at,
    if(__op = 'd', 1, 0)                                                     AS _deleted,
    toUnixTimestamp64Milli(now64())                                          AS _version
FROM ecommrt.order_items_kafka;

-- ── revenue_by_minute (pre-aggregated) ───────────────────────────────────────
--
-- SummingMergeTree merges rows with the same minute in the background, summing
-- revenue and orders. Queries must still GROUP BY + sum() to handle rows that
-- have not been merged yet. This avoids the runtime JOIN + FINAL on every
-- dashboard refresh.

CREATE TABLE IF NOT EXISTS ecommrt.revenue_by_minute
(
    minute  DateTime,
    revenue Float64,
    orders  UInt64
)
ENGINE = SummingMergeTree
ORDER BY minute
TTL minute + INTERVAL 2 YEAR DELETE;

CREATE MATERIALIZED VIEW IF NOT EXISTS ecommrt.revenue_by_minute_mv TO ecommrt.revenue_by_minute AS
SELECT
    toStartOfMinute(toDateTime(parseDateTime64BestEffortOrZero(o.created_at))) AS minute,
    sum(oi.price)                                                               AS revenue,
    count()                                                                     AS orders
FROM ecommrt.orders_kafka o
JOIN ecommrt.order_items oi ON o.order_id = oi.order_id
WHERE o.__op != 'd'
GROUP BY minute;

-- ── customers dictionary (customer_id → customer_unique_id lookup) ───────────
--
-- Postgres customer_id is a per-order anonymized key; customer_unique_id is the
-- stable identifier that groups multiple orders from the same person. Using a
-- Dictionary avoids a runtime JOIN on every query.

CREATE DICTIONARY IF NOT EXISTS ecommrt.customers_dict
(
    customer_id        String,
    customer_unique_id String
)
PRIMARY KEY customer_id
SOURCE(POSTGRESQL(
    host     'postgres'
    port     5432
    user     'user'
    password 'pass'
    db       'ecommrt'
    table    'customers'
))
LIFETIME(MIN 300 MAX 600)
LAYOUT(HASHED());

-- ── order_facts (live join view for ad-hoc queries) ───────────────────────────

CREATE VIEW IF NOT EXISTS ecommrt.order_facts AS
SELECT
    o.order_id,
    o.customer_id,
    o.order_purchase_timestamp,
    o.created_at,
    oi.order_item_id,
    oi.product_id,
    oi.seller_id,
    oi.price,
    oi.freight_value,
    oi.price + oi.freight_value AS total_value
FROM ecommrt.orders o FINAL
JOIN ecommrt.order_items oi FINAL ON o.order_id = oi.order_id
WHERE o._deleted = 0 AND oi._deleted = 0;
