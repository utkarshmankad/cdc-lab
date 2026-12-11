# Database & Lakehouse Schema Design: `cdc-lab`

## 1. Data Stores Overview
Based on [specs.md](file:///Users/utkarshmankad/Codes/cdc-lab/specs.md) and [architecture.md](file:///Users/utkarshmankad/Codes/cdc-lab/architecture.md), `cdc-lab` manages schemas across three distinct persistence layers:

| Data Store | Engine | Database / Namespace | Purpose | Migration Tool |
|---|---|---|---|---|
| **Source Retail DB** (`postgres-source`) | PostgreSQL 16 | `retail` (`public` schema) | Transactional retail OLTP tables + Debezium signal & heartbeat tables | Init SQL / Flyway |
| **Target Lakehouse** (`minio` + `iceberg-rest`) | Apache Iceberg v2 (Parquet) | `retail_bronze`, `retail_silver` | Append-only Bronze CDC log + LSN-guarded deduplicated Silver tables | Iceberg `UpdateSchema` |
| **Control-Plane DB** (`postgres-control-plane`) | PostgreSQL 16 | `control_plane`, `iceberg_catalog` | Control-Plane API state, idempotency, audit, experiments, alerts + Iceberg JDBC catalog metadata | Flyway |

---

## 2. Source Retail Database (`postgres-source`)

### 2.1 Logical Replication Configuration
- `wal_level = logical`, `max_replication_slots = 4`, `max_wal_senders = 4`.
- Publication: `CREATE PUBLICATION cdc_retail_pub FOR TABLE products, orders, order_items, price_changes, debezium_signal, cdc_heartbeat;`
- Replication Slot: `debezium_retail_slot` using the built-in `pgoutput` decoder.
- `REPLICA IDENTITY FULL` is set on the 4 retail tables (`products`, `orders`, `order_items`, `price_changes`) so Debezium captures full `before` images on updates/deletes; `REPLICA IDENTITY DEFAULT` is used on `debezium_signal` and `cdc_heartbeat`.

### 2.2 Entity-Relationship Diagram

```mermaid
erDiagram
    products ||--o{ order_items : "referenced in"
    orders ||--|{ order_items : "contains"
    products ||--o{ price_changes : "has history"

    products {
        uuid product_id PK
        varchar sku UK
        varchar name
        text description
        bigint price_cents
        char currency
        int stock_qty
        boolean is_active
        timestamptz created_at
        timestamptz updated_at
    }

    orders {
        uuid order_id PK
        varchar customer_ref
        varchar status
        bigint total_cents
        char currency
        timestamptz created_at
        timestamptz updated_at
    }

    order_items {
        uuid order_item_id PK
        uuid order_id FK
        uuid product_id FK
        int quantity
        bigint unit_price_cents
        timestamptz created_at
        timestamptz updated_at
    }

    price_changes {
        uuid price_change_id PK
        uuid product_id FK
        bigint old_price_cents
        bigint new_price_cents
        varchar reason
        varchar changed_by
        timestamptz changed_at
    }

    debezium_signal {
        varchar id PK
        varchar type
        varchar data
    }

    cdc_heartbeat {
        int id PK
        timestamptz ts
        bigint seq
    }
```

### 2.3 Table Definitions (`retail` DB)

1. **`products`**
   - `product_id UUID PRIMARY KEY DEFAULT gen_random_uuid()`
   - `sku VARCHAR(64) NOT NULL UNIQUE`
   - `name VARCHAR(255) NOT NULL`
   - `description TEXT`
   - `price_cents BIGINT NOT NULL CHECK (price_cents >= 0)`
   - `currency CHAR(3) NOT NULL DEFAULT 'USD'`
   - `stock_qty INT NOT NULL DEFAULT 0 CHECK (stock_qty >= 0)`
   - `is_active BOOLEAN NOT NULL DEFAULT TRUE`
   - `created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()`
   - `updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()`
   - *Schema Evolution Experiment (#3):* Adds nullable `category VARCHAR(64)` via `ALTER TABLE products ADD COLUMN category VARCHAR(64);` after the corresponding Iceberg schema expansion.

2. **`orders`**
   - `order_id UUID PRIMARY KEY DEFAULT gen_random_uuid()`
   - `customer_ref VARCHAR(64) NOT NULL`
   - `status VARCHAR(32) NOT NULL CHECK (status IN ('CREATED','CONFIRMED','SHIPPED','DELIVERED','CANCELLED'))`
   - `total_cents BIGINT NOT NULL CHECK (total_cents >= 0)`
   - `currency CHAR(3) NOT NULL DEFAULT 'USD'`
   - `created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()`
   - `updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()`
   - Index: `idx_orders_created_at ON orders(created_at DESC)`

3. **`order_items`**
   - `order_item_id UUID PRIMARY KEY DEFAULT gen_random_uuid()`
   - `order_id UUID NOT NULL REFERENCES orders(order_id) ON DELETE CASCADE`
   - `product_id UUID NOT NULL REFERENCES products(product_id)`
   - `quantity INT NOT NULL CHECK (quantity > 0)`
   - `unit_price_cents BIGINT NOT NULL CHECK (unit_price_cents >= 0)`
   - `created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()`
   - `updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()`
   - Unique Constraint: `uq_order_items_order_product UNIQUE (order_id, product_id)`
   - Indexes: `idx_order_items_order_id`, `idx_order_items_product_id`

4. **`price_changes`** (Append-mostly audit table)
   - `price_change_id UUID PRIMARY KEY DEFAULT gen_random_uuid()`
   - `product_id UUID NOT NULL REFERENCES products(product_id)`
   - `old_price_cents BIGINT NOT NULL CHECK (old_price_cents >= 0)`
   - `new_price_cents BIGINT NOT NULL CHECK (new_price_cents >= 0)`
   - `reason VARCHAR(128) NOT NULL`
   - `changed_by VARCHAR(64) NOT NULL`
   - `changed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()`
   - Index: `idx_price_changes_product_changed ON price_changes(product_id, changed_at DESC)`

5. **`debezium_signal`** (Incremental snapshot signaling table)
   - `id VARCHAR(42) PRIMARY KEY`
   - `type VARCHAR(32) NOT NULL` (e.g., `'execute-snapshot'`)
   - `data VARCHAR(2048)` (JSON payload: `{"data-collections": [...], "type": "incremental"}`)

6. **`cdc_heartbeat`** (Synthetic freshness liveness table)
   - `id INT PRIMARY KEY` (fixed row `id = 1`)
   - `ts TIMESTAMPTZ NOT NULL DEFAULT NOW()`
   - `seq BIGINT NOT NULL DEFAULT 0`
   - Updated by Debezium `heartbeat.action.query` every 15s so `p95` freshness remains measurable during idle periods.

---

## 3. Target Apache Iceberg Lakehouse (`retail_bronze` & `retail_silver`)

All target tables use **Apache Iceberg Format Version 2** (`format-version = 2`), Parquet compression (`zstd`), and MinIO warehouse path `s3://cdc-lakehouse/warehouse/`.

### 3.1 Bronze Layer (`retail_bronze`)
Append-only raw CDC event tables (`products_raw`, `orders_raw`, `order_items_raw`, `price_changes_raw`, `cdc_heartbeat_raw`). Duplicate at-least-once Kafka deliveries are intentionally retained in Bronze for raw auditability.

| Column | Iceberg Type | Description |
|---|---|---|
| `event_id` | `STRING` | Deterministic `topic:partition:offset` or UUID |
| `record_key` | `STRING` | Primary key string |
| `source_op` | `STRING` | `c`, `u`, `d`, `r` |
| `source_lsn` | `LONG` | PostgreSQL WAL LSN (`source.lsn`) |
| `source_tx_id` | `LONG` | Source transaction ID (`source.txId`, nullable) |
| `source_ts_ms` | `LONG` | Source commit/event timestamp epoch ms |
| `is_snapshot` | `BOOLEAN` | `true` when `op = 'r'` or `source.snapshot != 'false'` |
| `kafka_topic` | `STRING` | Source Kafka topic |
| `kafka_partition` | `INT` | Source Kafka partition |
| `kafka_offset` | `LONG` | Source Kafka offset |
| `before_json` | `STRING` | Serialized `before` struct (nullable) |
| `after_json` | `STRING` | Serialized `after` struct (nullable) |
| `ingest_ts` | `TIMESTAMPTZ` | Sink ingestion timestamp |

- **Partition Spec:** `days(ingest_ts)`

### 3.2 Silver Layer (`retail_silver`)
Deduplicated, current-state columnar tables using Iceberg v2 `merge-on-read` (`write.delete.mode=merge-on-read`, `write.update.mode=merge-on-read`) with **no foreign-key constraints** to tolerate cross-topic arrival skew.

#### Common CDC Guard & Soft-Delete Columns (present on all Silver tables)
| Column | Iceberg Type | Purpose |
|---|---|---|
| `source_lsn` | `LONG NOT NULL` | Monotonic WAL LSN guard; prevents duplicate replays and stale snapshot overwrites |
| `source_op` | `STRING NOT NULL` | Last applied operation (`c`, `u`, `d`, `r`) |
| `source_ts_ms` | `LONG NOT NULL` | Source timestamp (epoch ms) for freshness & ordering diagnostics |
| `is_snapshot` | `BOOLEAN NOT NULL` | `true` if last write came from snapshot read (`r`), `false` for live WAL |
| `is_deleted` | `BOOLEAN NOT NULL` | Soft-delete flag (`true` on `d`, `false` otherwise) |
| `deleted_at` | `TIMESTAMPTZ` | Soft-delete timestamp (nullable) |
| `silver_updated_at` | `TIMESTAMPTZ NOT NULL` | Sink commit timestamp |

#### Silver Table Schemas & Identifier Fields
1. **`retail_silver.products`** — Identifier field (PK): `product_id` (`UUID`/`STRING`), Partition: `bucket(4, product_id)`
   - Domain columns: `product_id`, `sku`, `name`, `description`, `price_cents`, `currency`, `stock_qty`, `is_active`, `created_at`, `updated_at` (+ nullable `category STRING` added during Schema Evolution Experiment #3) + CDC guard columns.
2. **`retail_silver.orders`** — Identifier field (PK): `order_id`, Partition: `days(created_at)`
   - Domain columns: `order_id`, `customer_ref`, `status`, `total_cents`, `currency`, `created_at`, `updated_at` + CDC guard columns.
3. **`retail_silver.order_items`** — Identifier field (PK): `order_item_id`, Partition: `bucket(8, order_id)`
   - Domain columns: `order_item_id`, `order_id`, `product_id`, `quantity`, `unit_price_cents`, `created_at`, `updated_at` + CDC guard columns.
4. **`retail_silver.price_changes`** — Identifier field (PK): `price_change_id`, Partition: `days(changed_at)`
   - Domain columns: `price_change_id`, `product_id`, `old_price_cents`, `new_price_cents`, `reason`, `changed_by`, `changed_at` + CDC guard columns.
5. **`retail_silver.cdc_heartbeat`** — Identifier field (PK): `id` (`INT`), Unpartitioned
   - Domain columns: `id`, `ts`, `seq` + CDC guard columns.

---

## 4. Dedicated Control-Plane Database (`postgres-control-plane`)

`postgres-control-plane` hosts two isolated databases:
- `iceberg_catalog`: Managed automatically by the Iceberg REST JDBC catalog (`iceberg_tables`, `iceberg_namespace_properties`).
- `control_plane`: Managed via **Flyway** (`modules/control-plane-api/src/main/resources/db/migration/`).

### 4.1 Entity-Relationship Diagram (`control_plane` DB)

```mermaid
erDiagram
    cdc_sources ||--o{ snapshot_requests : "triggers"
    cdc_sources ||--o{ connector_audit_events : "audits"
    cdc_sources ||--o{ experiment_runs : "targets"

    cdc_sources {
        uuid source_id PK
        varchar name UK
        varchar connector_name UK
        varchar db_host
        int db_port
        varchar db_name
        varchar slot_name
        varchar publication_name
        text table_include_list
        varchar status
        jsonb config_json
        varchar created_by
        timestamptz created_at
        timestamptz updated_at
    }

    snapshot_requests {
        uuid snapshot_id PK
        uuid source_id FK
        varchar signal_id UK
        jsonb tables_json
        text additional_condition
        varchar status
        varchar requested_by
        timestamptz requested_at
        timestamptz completed_at
    }

    connector_audit_events {
        uuid audit_id PK
        uuid source_id FK
        varchar correlation_id
        varchar action
        varchar actor
        varchar outcome
        jsonb details_json
        timestamptz created_at
    }

    idempotency_records {
        varchar idempotency_key PK
        varchar request_method
        varchar request_path
        char request_hash
        varchar status
        int response_status
        jsonb response_body
        timestamptz created_at
        timestamptz expires_at
    }

    experiment_runs {
        uuid experiment_id PK
        uuid source_id FK
        varchar experiment_type
        varchar status
        timestamptz started_at
        timestamptz ended_at
        jsonb summary_json
    }

    alert_events {
        uuid alert_event_id PK
        varchar alert_name
        varchar status
        varchar severity
        jsonb labels_json
        jsonb annotations_json
        timestamptz starts_at
        timestamptz ends_at
        timestamptz received_at
    }
```

### 4.2 Cursor Pagination & Retention Indexes (`control_plane` DB)
Every collection queried by cursor pagination (`GET /api/v1/sources`, `GET /api/v1/sources/{id}/snapshots`, `GET /api/v1/audits`, `GET /api/v1/experiments`, `GET /api/v1/alerts`) is backed by a deterministic descending composite B-tree index `(created_at DESC, <pk> DESC)` (or `(requested_at DESC, snapshot_id DESC)` / `(received_at DESC, alert_event_id DESC)`):
- `idx_cdc_sources_cursor ON cdc_sources (created_at DESC, source_id DESC)`
- `idx_snapshot_requests_cursor ON snapshot_requests (source_id, requested_at DESC, snapshot_id DESC)`
- `idx_audit_events_cursor ON connector_audit_events (created_at DESC, audit_id DESC)`
- `idx_experiment_runs_cursor ON experiment_runs (started_at DESC, experiment_id DESC)`
- `idx_alert_events_cursor ON alert_events (received_at DESC, alert_event_id DESC)`
- `idx_idempotency_expires_at ON idempotency_records (expires_at)` (for scheduled TTL cleanup)
