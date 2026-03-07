-- ============================================================
-- Batch Pipeline: PostgreSQL Initialization
-- Creates schemas, file tracking, and raw landing tables
-- ============================================================

-- Schemas
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS snapshots;

-- ============================================================
-- File Load Tracking (who loaded what, when, how many rows)
-- ============================================================
CREATE TABLE raw.file_load_log (
    load_id         SERIAL PRIMARY KEY,
    file_name       VARCHAR(500) NOT NULL,
    file_path       VARCHAR(1000) NOT NULL,
    file_size_bytes BIGINT,
    file_hash       VARCHAR(64),
    target_table    VARCHAR(200),
    row_count       INTEGER,
    status          VARCHAR(20) DEFAULT 'pending'
                    CHECK (status IN ('pending', 'loading', 'loaded', 'failed', 'archived')),
    error_message   TEXT,
    started_at      TIMESTAMP,
    completed_at    TIMESTAMP,
    created_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_file_load_status ON raw.file_load_log(status);
CREATE INDEX idx_file_load_hash ON raw.file_load_log(file_hash);

-- ============================================================
-- Raw Tables (ALL VARCHAR — exact file contents, no type casting)
-- dbt will handle cleaning and casting in the staging layer
-- ============================================================

CREATE TABLE raw.orders (
    order_id        VARCHAR(50),
    customer_id     VARCHAR(50),
    order_date      VARCHAR(50),
    status          VARCHAR(50),
    total_amount    VARCHAR(50),
    currency        VARCHAR(10),
    payment_method  VARCHAR(50),
    created_at      VARCHAR(50),
    updated_at      VARCHAR(50),
    _file_name      VARCHAR(500),
    _loaded_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    _load_id        INTEGER REFERENCES raw.file_load_log(load_id)
);

CREATE TABLE raw.customers (
    customer_id     VARCHAR(50),
    first_name      VARCHAR(200),
    last_name       VARCHAR(200),
    email           VARCHAR(300),
    phone           VARCHAR(50),
    city            VARCHAR(200),
    state           VARCHAR(100),
    country         VARCHAR(100),
    created_at      VARCHAR(50),
    updated_at      VARCHAR(50),
    _file_name      VARCHAR(500),
    _loaded_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    _load_id        INTEGER REFERENCES raw.file_load_log(load_id)
);

CREATE TABLE raw.products (
    product_id      VARCHAR(50),
    product_name    VARCHAR(500),
    category        VARCHAR(200),
    sub_category    VARCHAR(200),
    price           VARCHAR(50),
    cost            VARCHAR(50),
    is_active       VARCHAR(10),
    created_at      VARCHAR(50),
    _file_name      VARCHAR(500),
    _loaded_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    _load_id        INTEGER REFERENCES raw.file_load_log(load_id)
);

CREATE TABLE raw.order_items (
    order_item_id   VARCHAR(50),
    order_id        VARCHAR(50),
    product_id      VARCHAR(50),
    quantity        VARCHAR(50),
    unit_price      VARCHAR(50),
    discount_pct    VARCHAR(50),
    _file_name      VARCHAR(500),
    _loaded_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    _load_id        INTEGER REFERENCES raw.file_load_log(load_id)
);

-- ============================================================
-- Grants
-- ============================================================
GRANT ALL ON SCHEMA raw TO pipeline_user;
GRANT ALL ON SCHEMA staging TO pipeline_user;
GRANT ALL ON SCHEMA snapshots TO pipeline_user;
GRANT ALL ON ALL TABLES IN SCHEMA raw TO pipeline_user;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA raw TO pipeline_user;
