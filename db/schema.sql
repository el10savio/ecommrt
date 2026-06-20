CREATE TABLE IF NOT EXISTS customers (
    customer_id         TEXT PRIMARY KEY,
    customer_unique_id  TEXT,
    customer_city       TEXT,
    customer_state      TEXT
);

CREATE TABLE IF NOT EXISTS products (
    product_id            TEXT PRIMARY KEY,
    product_category_name TEXT,
    price                 NUMERIC
);

CREATE TABLE IF NOT EXISTS sellers (
    seller_id    TEXT PRIMARY KEY,
    seller_city  TEXT,
    seller_state TEXT
);

CREATE TABLE IF NOT EXISTS orders (
    order_id                    TEXT PRIMARY KEY,
    customer_id                 TEXT,
    order_purchase_timestamp    TIMESTAMP,
    created_at                  TIMESTAMPTZ DEFAULT now(),
    updated_at                  TIMESTAMPTZ DEFAULT now()
);

CREATE TABLE IF NOT EXISTS order_items (
    order_id            TEXT,
    order_item_id       INT,
    product_id          TEXT,
    seller_id           TEXT,
    shipping_limit_date TIMESTAMP,
    price               NUMERIC,
    freight_value       NUMERIC,
    created_at          TIMESTAMPTZ DEFAULT now(),
    updated_at          TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (order_id, order_item_id)
);
