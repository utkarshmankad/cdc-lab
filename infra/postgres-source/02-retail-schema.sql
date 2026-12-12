-- postgres-source initialisation, step 2: retail schema, CDC tables, publication and grants.
-- database.md section 2 (DDL, replica identity, publication) and security.md section 4 (grants).
-- Runs once, from /docker-entrypoint-initdb.d, in database "retail" as the bootstrap superuser.
-- Every row in this database is synthetic (security.md section 6.1).

\set ON_ERROR_STOP on

BEGIN;

-- Retail domain tables -------------------------------------------------------------------------

CREATE TABLE products (
    product_id  UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    sku         VARCHAR(64)  NOT NULL UNIQUE,
    name        VARCHAR(255) NOT NULL,
    description TEXT,
    price_cents BIGINT       NOT NULL CHECK (price_cents >= 0),
    currency    CHAR(3)      NOT NULL DEFAULT 'USD',
    stock_qty   INT          NOT NULL DEFAULT 0 CHECK (stock_qty >= 0),
    is_active   BOOLEAN      NOT NULL DEFAULT TRUE,
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE orders (
    order_id     UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    customer_ref VARCHAR(64) NOT NULL,
    status       VARCHAR(32) NOT NULL
                 CHECK (status IN ('CREATED', 'CONFIRMED', 'SHIPPED', 'DELIVERED', 'CANCELLED')),
    total_cents  BIGINT      NOT NULL CHECK (total_cents >= 0),
    currency     CHAR(3)     NOT NULL DEFAULT 'USD',
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_orders_created_at ON orders (created_at DESC);

CREATE TABLE order_items (
    order_item_id    UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id         UUID        NOT NULL REFERENCES orders (order_id) ON DELETE CASCADE,
    product_id       UUID        NOT NULL REFERENCES products (product_id),
    quantity         INT         NOT NULL CHECK (quantity > 0),
    unit_price_cents BIGINT      NOT NULL CHECK (unit_price_cents >= 0),
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_order_items_order_product UNIQUE (order_id, product_id)
);
CREATE INDEX idx_order_items_order_id ON order_items (order_id);
CREATE INDEX idx_order_items_product_id ON order_items (product_id);

CREATE TABLE price_changes (
    price_change_id UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    product_id      UUID         NOT NULL REFERENCES products (product_id),
    old_price_cents BIGINT       NOT NULL CHECK (old_price_cents >= 0),
    new_price_cents BIGINT       NOT NULL CHECK (new_price_cents >= 0),
    reason          VARCHAR(128) NOT NULL,
    changed_by      VARCHAR(64)  NOT NULL,
    changed_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_price_changes_product_changed ON price_changes (product_id, changed_at DESC);

-- Full before-images on update/delete for the 4 retail tables (database.md section 2.1).
ALTER TABLE products      REPLICA IDENTITY FULL;
ALTER TABLE orders        REPLICA IDENTITY FULL;
ALTER TABLE order_items   REPLICA IDENTITY FULL;
ALTER TABLE price_changes REPLICA IDENTITY FULL;

-- CDC support tables ---------------------------------------------------------------------------

-- Debezium source-channel signals (incremental snapshots).
CREATE TABLE debezium_signal (
    id   VARCHAR(42)   PRIMARY KEY,
    type VARCHAR(32)   NOT NULL,
    data VARCHAR(2048)
);

-- Freshness heartbeat: a single row (id = 1) updated by the connector's heartbeat.action.query.
CREATE TABLE cdc_heartbeat (
    id  INT         PRIMARY KEY,
    ts  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    seq BIGINT      NOT NULL DEFAULT 0
);
INSERT INTO cdc_heartbeat (id) VALUES (1);

-- Experiment-only WAL generator; deliberately NOT in the publication (database.md section 2.3).
CREATE TABLE wal_ballast (
    id     BIGSERIAL PRIMARY KEY,
    filler TEXT      NOT NULL
);

-- Publication: exactly the 6 captured tables (security.md section 6.2). Owned by the bootstrap
-- superuser, so the connector runs with publication.autocreate.mode=disabled.
CREATE PUBLICATION cdc_retail_pub
    FOR TABLE products, orders, order_items, price_changes, debezium_signal, cdc_heartbeat;

-- Ownership and grants (security.md section 4) -------------------------------------------------

-- schema_evolver owns the 4 retail tables: PostgreSQL requires ownership for ALTER TABLE.
ALTER TABLE products      OWNER TO schema_evolver;
ALTER TABLE orders        OWNER TO schema_evolver;
ALTER TABLE order_items   OWNER TO schema_evolver;
ALTER TABLE price_changes OWNER TO schema_evolver;

-- debezium_replicator: read the retail tables; write incremental-snapshot watermarks;
-- write (never read) the heartbeat row. LOGIN and REPLICATION are set in 01-roles.sh.
GRANT SELECT ON products, orders, order_items, price_changes TO debezium_replicator;
GRANT SELECT, INSERT, DELETE ON debezium_signal TO debezium_replicator;
GRANT INSERT, UPDATE ON cdc_heartbeat TO debezium_replicator;

-- cp_signal_writer: queue incremental snapshots for control-plane-api.
GRANT SELECT, INSERT ON debezium_signal TO cp_signal_writer;

-- traffic_gen_user: retail DML and the WAL ballast churn.
GRANT SELECT, INSERT, UPDATE, DELETE ON products, orders, order_items, price_changes, wal_ballast
    TO traffic_gen_user;
GRANT USAGE ON SEQUENCE wal_ballast_id_seq TO traffic_gen_user;

-- cp_slot_admin and postgres_exporter get no table privileges (pg_monitor is granted in 01-roles.sh).

COMMIT;
