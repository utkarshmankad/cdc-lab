-- Flyway runs as cp_flyway. Grant DML only on domain tables, never on schema history.

CREATE TABLE cdc_sources (
    source_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    name varchar NOT NULL,
    connector_name varchar NOT NULL,
    db_host varchar NOT NULL,
    db_port int CHECK (db_port BETWEEN 1 AND 65535) NOT NULL,
    db_name varchar NOT NULL,
    slot_name varchar NOT NULL,
    publication_name varchar NOT NULL,
    table_include_list text NOT NULL,
    status varchar NOT NULL,
    config_json jsonb NOT NULL,
    created_by varchar NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    deleted_at timestamptz
);

CREATE TABLE snapshot_requests (
    snapshot_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    source_id uuid NOT NULL REFERENCES cdc_sources(source_id),
    signal_id varchar NOT NULL UNIQUE,
    tables_json jsonb NOT NULL,
    additional_condition text,
    status varchar NOT NULL,
    requested_by varchar NOT NULL,
    requested_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz
);

CREATE TABLE connector_audit_events (
    audit_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    source_id uuid REFERENCES cdc_sources(source_id),
    correlation_id varchar,
    action varchar NOT NULL,
    actor varchar NOT NULL,
    outcome varchar NOT NULL,
    details_json jsonb,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE idempotency_records (
    client_id varchar NOT NULL,
    idempotency_key varchar(128) NOT NULL,
    request_method varchar NOT NULL,
    request_path varchar NOT NULL,
    request_hash char(64) NOT NULL,
    status varchar CHECK (status IN ('IN_PROGRESS', 'COMPLETED')) NOT NULL,
    response_status int,
    response_body jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz NOT NULL DEFAULT (now() + interval '24 hours'),
    PRIMARY KEY (client_id, idempotency_key)
);

CREATE TABLE experiment_runs (
    experiment_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    source_id uuid REFERENCES cdc_sources(source_id),
    experiment_type varchar NOT NULL,
    status varchar NOT NULL,
    started_at timestamptz NOT NULL DEFAULT now(),
    ended_at timestamptz,
    summary_json jsonb
);

CREATE TABLE alert_events (
    alert_event_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    dedup_hash char(64) NOT NULL UNIQUE,
    alert_name varchar NOT NULL,
    status varchar NOT NULL,
    severity varchar NOT NULL,
    labels_json jsonb NOT NULL,
    annotations_json jsonb NOT NULL,
    starts_at timestamptz NOT NULL,
    ends_at timestamptz,
    received_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE dlq_events (
    dlq_event_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    kafka_topic varchar NOT NULL,
    kafka_partition int NOT NULL,
    kafka_offset bigint NOT NULL,
    source_topic varchar NOT NULL,
    source_partition int NOT NULL,
    source_offset bigint NOT NULL,
    error_class varchar NOT NULL,
    sanitized_reason text NOT NULL,
    correlation_id varchar,
    failed_at timestamptz NOT NULL,
    indexed_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX idx_cdc_sources_cursor ON cdc_sources (created_at DESC, source_id DESC);

CREATE INDEX idx_snapshot_requests_cursor ON snapshot_requests (source_id, requested_at DESC, snapshot_id DESC);

CREATE INDEX idx_audit_events_cursor ON connector_audit_events (created_at DESC, audit_id DESC);

CREATE INDEX idx_experiment_runs_cursor ON experiment_runs (started_at DESC, experiment_id DESC);

CREATE INDEX idx_alert_events_cursor ON alert_events (received_at DESC, alert_event_id DESC);

CREATE INDEX idx_dlq_events_cursor ON dlq_events (indexed_at DESC, dlq_event_id DESC);

CREATE UNIQUE INDEX uq_dlq_events_offset ON dlq_events (kafka_topic, kafka_partition, kafka_offset);

CREATE UNIQUE INDEX uq_cdc_sources_name_active ON cdc_sources (name) WHERE status <> 'DELETED';

CREATE UNIQUE INDEX uq_cdc_sources_connector_active ON cdc_sources (connector_name) WHERE status <> 'DELETED';

CREATE INDEX idx_idempotency_expires_at ON idempotency_records (expires_at);

GRANT SELECT, INSERT, UPDATE, DELETE ON
    cdc_sources,
    snapshot_requests,
    connector_audit_events,
    idempotency_records,
    experiment_runs,
    alert_events,
    dlq_events
TO cp_app_user;
