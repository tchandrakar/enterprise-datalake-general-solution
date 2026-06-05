-- =========================================================
--  postgres init.sql
--  Runs once at first boot via /docker-entrypoint-initdb.d/.
--  Creates:
--    * iceberg_catalog DB + role  -- backs the Iceberg JDBC catalog
--    * control_plane    DB + role  -- backs control-plane-api job history
--  Defaults can be overridden via env (the entrypoint substitutes
--  $POSTGRES_USER and friends BEFORE this runs, but role passwords
--  are inlined here so the file is self-contained for the POC).
-- =========================================================

\set ON_ERROR_STOP on
\echo '== Datalake POC: bootstrapping iceberg_catalog and control_plane =='

-- -------- Iceberg JDBC catalog --------
CREATE ROLE iceberg WITH LOGIN PASSWORD 'iceberg_change_me';
ALTER  ROLE iceberg SET search_path = public;
COMMENT ON ROLE iceberg IS 'Owner of the Iceberg JDBC catalog tables (iceberg_tables, iceberg_namespace_properties).';

CREATE DATABASE iceberg_catalog
    WITH OWNER     = iceberg
         ENCODING  = 'UTF8'
         LC_COLLATE= 'en_US.utf8'
         LC_CTYPE  = 'en_US.utf8'
         TEMPLATE  = template0;
COMMENT ON DATABASE iceberg_catalog
    IS 'Apache Iceberg JDBC catalog backing store. Tables auto-created by Iceberg on first use.';

GRANT ALL PRIVILEGES ON DATABASE iceberg_catalog TO iceberg;

-- -------- Control-plane API --------
CREATE ROLE control_plane WITH LOGIN PASSWORD 'control_plane_change_me';
COMMENT ON ROLE control_plane IS 'Owner of the control-plane-api application schema.';

CREATE DATABASE control_plane
    WITH OWNER     = control_plane
         ENCODING  = 'UTF8'
         LC_COLLATE= 'en_US.utf8'
         LC_CTYPE  = 'en_US.utf8'
         TEMPLATE  = template0;
COMMENT ON DATABASE control_plane
    IS 'Persistence for control-plane-api: job runs, ingestion audit, replay log.';

GRANT ALL PRIVILEGES ON DATABASE control_plane TO control_plane;

-- -------- Bootstrap the control_plane schema --------
\connect control_plane control_plane

-- Spark / streaming job runs the control-plane orchestrated.
CREATE TABLE IF NOT EXISTS job_runs (
    id                BIGSERIAL PRIMARY KEY,
    job_name          TEXT        NOT NULL,             -- e.g. 'bronze-ingestor', 'gold-aggregator'
    submission_id     TEXT        UNIQUE,               -- Spark submissionId from the REST API
    app_id            TEXT,                             -- Spark application id once running
    state             TEXT        NOT NULL,             -- SUBMITTED|RUNNING|FINISHED|FAILED|KILLED
    submitted_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at        TIMESTAMPTZ,
    finished_at       TIMESTAMPTZ,
    submitted_by      TEXT,
    spark_master_url  TEXT,
    config_json       JSONB       NOT NULL DEFAULT '{}'::jsonb,
    last_error        TEXT
);
CREATE INDEX IF NOT EXISTS ix_job_runs_state         ON job_runs (state);
CREATE INDEX IF NOT EXISTS ix_job_runs_submitted_at  ON job_runs (submitted_at DESC);
CREATE INDEX IF NOT EXISTS ix_job_runs_job_name      ON job_runs (job_name, submitted_at DESC);

-- Producer-svc ingestion attempts (every Kafka pointer emitted).
CREATE TABLE IF NOT EXISTS ingestion_events (
    id                BIGSERIAL PRIMARY KEY,
    event_id          UUID        UNIQUE NOT NULL,      -- envelope.event_id
    dataset_id        TEXT        NOT NULL,
    dataset_version   TEXT        NOT NULL,
    s3_path           TEXT        NOT NULL,
    format            TEXT        NOT NULL,
    ingest_mode       TEXT        NOT NULL,
    row_count_hint    BIGINT,
    checksum_md5      TEXT,
    kafka_topic       TEXT        NOT NULL,
    kafka_partition   INTEGER,
    kafka_offset      BIGINT,
    producer_id       TEXT,
    event_ts          TIMESTAMPTZ NOT NULL,
    received_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    status            TEXT        NOT NULL DEFAULT 'PUBLISHED',  -- PUBLISHED|REPLAYED|FAILED
    error_message     TEXT
);
CREATE INDEX IF NOT EXISTS ix_ingestion_dataset_ts ON ingestion_events (dataset_id, event_ts DESC);
CREATE INDEX IF NOT EXISTS ix_ingestion_status     ON ingestion_events (status);

-- Pointer replay history (manual re-emit from UI).
CREATE TABLE IF NOT EXISTS replay_log (
    id                BIGSERIAL PRIMARY KEY,
    original_event_id UUID        NOT NULL,
    new_event_id      UUID        NOT NULL,
    requested_by      TEXT        NOT NULL,
    requested_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    reason            TEXT,
    CONSTRAINT fk_replay_original
        FOREIGN KEY (original_event_id) REFERENCES ingestion_events (event_id)
);
CREATE INDEX IF NOT EXISTS ix_replay_requested_at ON replay_log (requested_at DESC);

-- Topology / health cache (refreshed by control-plane-api).
CREATE TABLE IF NOT EXISTS service_health_cache (
    service_name      TEXT        PRIMARY KEY,
    status            TEXT        NOT NULL,             -- UP|DEGRADED|DOWN|UNKNOWN
    detail            JSONB       NOT NULL DEFAULT '{}'::jsonb,
    checked_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- User-authored DAG overlay edited from the UI ("Customize DAG"). A single row
-- keyed 'default' holds the JSON overlay (addedNodes/removedNodeIds/renamed/
-- addedEdges/removedEdgeIds) that the UI merges on top of the static topology.
CREATE TABLE IF NOT EXISTS topology_customization (
    id                TEXT        PRIMARY KEY DEFAULT 'default',
    overlay           JSONB       NOT NULL DEFAULT '{}'::jsonb,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- No-code silver/gold transform definitions authored from the UI ("Transform
-- Builder"). The full TransformDefinition JSON lives authoritatively in the
-- `definition` column; id/layer/target_table/enabled are denormalized for cheap
-- filtering. The Spark "config-transformer" engine reads the enabled set and
-- compiles each row into a SELECT/JOIN/GROUP BY plan, then MERGEs into
-- target_table. Layer rule (enforced by control-plane-api): silver reads
-- bronze.*, gold reads silver.*.
CREATE TABLE IF NOT EXISTS transform_definition (
    id                TEXT        PRIMARY KEY,
    layer             TEXT        NOT NULL,             -- 'silver' | 'gold'
    target_table      TEXT        NOT NULL,             -- e.g. 'gold.provider_payments'
    definition        JSONB       NOT NULL,             -- full TransformDefinition JSON (authoritative)
    enabled           BOOLEAN     NOT NULL DEFAULT TRUE,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_transform_def_layer ON transform_definition(layer);

GRANT ALL ON ALL TABLES    IN SCHEMA public TO control_plane;
GRANT ALL ON ALL SEQUENCES IN SCHEMA public TO control_plane;

\echo '== Datalake POC: bootstrap complete =='

-- =========================================================
--  AUDIT LOG  (database `audit_log`, schema `audit`)
--  Central, append-only audit trail for the whole lakehouse.
--  Written by:
--    * Scala AuditLogger (lakehouse-common) - from every Spark
--      transformer: audit_event / batch_history / merge_metrics /
--      schema_evolution / dlq_events.
--    * Java AuditService (lakehouse-audit-java) - from control-plane:
--      job_lifecycle / replay_log (+ reads the tables above).
--
--  This whole section is idempotent: re-running it on an already
--  bootstrapped cluster is a no-op (role/db guarded by DO-blocks,
--  schema + tables + indexes all use IF NOT EXISTS). It does NOT
--  touch the iceberg_catalog or control_plane objects above.
--  Connection defaults expected by AuditConfig:
--    AUDIT_JDBC_URL = jdbc:postgresql://postgres:5432/audit_log
--    AUDIT_JDBC_USER = audit   AUDIT_JDBC_PASSWORD = audit_change_me
-- =========================================================
\echo '== Datalake POC: bootstrapping audit_log =='

-- Reconnect as the bootstrap superuser. The control_plane section above left the
-- session connected as the non-superuser `control_plane` role, which lacks
-- privileges to CREATE ROLE / CREATE DATABASE. Switch back to the postgres superuser.
\connect postgres postgres

-- -------- audit role (idempotent) --------
DO
$$
BEGIN
   IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'audit') THEN
      CREATE ROLE audit WITH LOGIN PASSWORD 'audit_change_me';
   END IF;
END
$$;
COMMENT ON ROLE audit IS 'Owner/writer of the central audit schema (audit_log.audit.*).';

-- -------- audit_log database (idempotent) --------
-- CREATE DATABASE cannot run inside a transaction/DO-block, so guard it with
-- a \gexec that only emits the statement when the db is absent. (Single-line
-- string literal: SQL does NOT concatenate adjacent string literals.)
SELECT 'CREATE DATABASE audit_log WITH OWNER = audit ENCODING = ''UTF8'' LC_COLLATE = ''en_US.utf8'' LC_CTYPE = ''en_US.utf8'' TEMPLATE = template0'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'audit_log')
\gexec

GRANT ALL PRIVILEGES ON DATABASE audit_log TO audit;

-- -------- audit schema + tables --------
\connect audit_log audit

CREATE SCHEMA IF NOT EXISTS audit AUTHORIZATION audit;
COMMENT ON SCHEMA audit IS 'Central append-only audit trail for the lakehouse POC.';

-- (1) Generic structured events.
CREATE TABLE IF NOT EXISTS audit.audit_event (
    event_id      UUID         PRIMARY KEY,
    event_ts      TIMESTAMPTZ  NOT NULL DEFAULT now(),
    service_name  TEXT         NOT NULL,
    event_type    TEXT         NOT NULL,
    severity      TEXT         NOT NULL DEFAULT 'INFO',
    dataset_id    TEXT,
    table_name    TEXT,
    payload       JSONB,
    created_at    TIMESTAMPTZ  NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_audit_event_ts        ON audit.audit_event (event_ts DESC);
CREATE INDEX IF NOT EXISTS ix_audit_event_svc_ts    ON audit.audit_event (service_name, event_ts DESC);
CREATE INDEX IF NOT EXISTS ix_audit_event_payload   ON audit.audit_event USING GIN (payload);

-- (2) One row per streaming micro-batch / job slice.
CREATE TABLE IF NOT EXISTS audit.batch_history (
    service_name           TEXT,
    query_name             TEXT,
    batch_id               TEXT,
    started_at             TIMESTAMPTZ,
    ended_at               TIMESTAMPTZ,
    duration_ms            BIGINT,
    rows_in                BIGINT,
    rows_out               BIGINT,
    status                 TEXT,
    error                  TEXT,
    source_snapshot_id     TEXT,
    committed_snapshot_id  TEXT,
    PRIMARY KEY (service_name, query_name, batch_id)
);
CREATE INDEX IF NOT EXISTS ix_batch_history_ended_at ON audit.batch_history (ended_at DESC);

-- (3) Control-plane job lifecycle (start/stop/replay actions).
CREATE TABLE IF NOT EXISTS audit.job_lifecycle (
    id         BIGSERIAL    PRIMARY KEY,
    job_id     TEXT         NOT NULL,
    action     TEXT         NOT NULL,
    actor      TEXT,
    outcome    TEXT,
    detail     TEXT,
    event_ts   TIMESTAMPTZ  NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_job_lifecycle_ts ON audit.job_lifecycle (event_ts DESC);

-- (4) Pointer replay actions issued from the UI / control-plane.
CREATE TABLE IF NOT EXISTS audit.replay_log (
    id           BIGSERIAL    PRIMARY KEY,
    dataset_id   TEXT,
    s3_path      TEXT,
    ingest_mode  TEXT,
    event_id     UUID,
    actor        TEXT,
    outcome      TEXT,
    event_ts     TIMESTAMPTZ  NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_replay_log_ts ON audit.replay_log (event_ts DESC);

-- (5) Detected schema changes against bronze/silver/gold tables.
CREATE TABLE IF NOT EXISTS audit.schema_evolution (
    id           BIGSERIAL    PRIMARY KEY,
    table_name   TEXT         NOT NULL,
    change_type  TEXT         NOT NULL,
    column_name  TEXT,
    old_type     TEXT,
    new_type     TEXT,
    detail       JSONB,
    detected_by  TEXT,
    event_ts     TIMESTAMPTZ  NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_schema_evolution_ts ON audit.schema_evolution (event_ts DESC);

-- (6) MERGE insert/update/delete counts (silver/gold MoR).
CREATE TABLE IF NOT EXISTS audit.merge_metrics (
    id             BIGSERIAL    PRIMARY KEY,
    service_name   TEXT         NOT NULL,
    target_table   TEXT         NOT NULL,
    batch_id       TEXT,
    rows_inserted  BIGINT,
    rows_updated   BIGINT,
    rows_deleted   BIGINT,
    event_ts       TIMESTAMPTZ  NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_merge_metrics_ts ON audit.merge_metrics (event_ts DESC);

-- (7) Dead-letter: records that failed FHIR / US-Core validation.
CREATE TABLE IF NOT EXISTS audit.dlq_events (
    id                   BIGSERIAL    PRIMARY KEY,
    service_name         TEXT         NOT NULL,
    source_bronze_table  TEXT,
    resource_type        TEXT,
    natural_key          TEXT,
    validation_errors    JSONB,
    raw_payload          TEXT,
    event_ts             TIMESTAMPTZ  NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_dlq_events_ts ON audit.dlq_events (event_ts DESC);

-- The audit role owns the schema; make sure it can read/write everything,
-- including objects created by a different superuser on re-run.
GRANT USAGE  ON SCHEMA audit TO audit;
GRANT ALL ON ALL TABLES    IN SCHEMA audit TO audit;
GRANT ALL ON ALL SEQUENCES IN SCHEMA audit TO audit;
ALTER DEFAULT PRIVILEGES IN SCHEMA audit GRANT ALL ON TABLES    TO audit;
ALTER DEFAULT PRIVILEGES IN SCHEMA audit GRANT ALL ON SEQUENCES TO audit;

\echo '== Datalake POC: audit_log ready =='
