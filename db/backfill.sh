#!/usr/bin/env bash
set -euo pipefail

DATA_DIR="${DATA_DIR:-./data/olist}"

echo "Truncating reference tables..."
docker exec ecommrt_postgres psql -U user -d ecommrt \
  -c "TRUNCATE customers, products, sellers, order_items;"

echo "Copying files into container..."
docker cp "${DATA_DIR}/olist_customers_dataset.csv"    ecommrt_postgres:/tmp/
docker cp "${DATA_DIR}/olist_products_dataset.csv"     ecommrt_postgres:/tmp/
docker cp "${DATA_DIR}/olist_sellers_dataset.csv"      ecommrt_postgres:/tmp/
docker cp "${DATA_DIR}/olist_order_items_dataset.csv"  ecommrt_postgres:/tmp/

echo "Loading customers..."
docker exec ecommrt_postgres psql -U user -d ecommrt -c "
  CREATE TEMP TABLE _tmp_customers (
    customer_id              TEXT,
    customer_unique_id       TEXT,
    customer_zip_code_prefix TEXT,
    customer_city            TEXT,
    customer_state           TEXT
  );
  COPY _tmp_customers FROM '/tmp/olist_customers_dataset.csv' CSV HEADER;
  INSERT INTO customers (customer_id, customer_unique_id, customer_city, customer_state)
    SELECT customer_id, customer_unique_id, customer_city, customer_state FROM _tmp_customers;
"

echo "Loading products..."
docker exec ecommrt_postgres psql -U user -d ecommrt -c "
  CREATE TEMP TABLE _tmp_products (
    product_id                 TEXT,
    product_category_name      TEXT,
    product_name_lenght        TEXT,
    product_description_lenght TEXT,
    product_photos_qty         TEXT,
    product_weight_g           TEXT,
    product_length_cm          TEXT,
    product_height_cm          TEXT,
    product_width_cm           TEXT
  );
  COPY _tmp_products FROM '/tmp/olist_products_dataset.csv' CSV HEADER;
  INSERT INTO products (product_id, product_category_name)
    SELECT product_id, product_category_name FROM _tmp_products;
"

echo "Loading sellers..."
docker exec ecommrt_postgres psql -U user -d ecommrt -c "
  CREATE TEMP TABLE _tmp_sellers (
    seller_id              TEXT,
    seller_zip_code_prefix TEXT,
    seller_city            TEXT,
    seller_state           TEXT
  );
  COPY _tmp_sellers FROM '/tmp/olist_sellers_dataset.csv' CSV HEADER;
  INSERT INTO sellers (seller_id, seller_city, seller_state)
    SELECT seller_id, seller_city, seller_state FROM _tmp_sellers;
"

echo "Loading order_items..."
docker exec ecommrt_postgres psql -U user -d ecommrt -c "
  COPY order_items (order_id, order_item_id, product_id, seller_id, shipping_limit_date, price, freight_value)
  FROM '/tmp/olist_order_items_dataset.csv' CSV HEADER;
"

echo "Backfill complete."
