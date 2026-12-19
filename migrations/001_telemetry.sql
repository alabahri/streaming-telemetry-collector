-- Production PostgreSQL 16 schema for multi-tenant OTLP telemetry collector
-- Enforces FORCE ROW LEVEL SECURITY, composite trace lookup index, and partial error index.

CREATE TABLE IF NOT EXISTS telemetry_spans (
    id            BIGSERIAL PRIMARY KEY,
    tenant_id     TEXT NOT NULL,
    trace_id      TEXT NOT NULL,
    span_id       TEXT NOT NULL,
    parent_id     TEXT NOT NULL DEFAULT '',
    service_name  TEXT NOT NULL,
    name          TEXT NOT NULL,
    status_code   TEXT NOT NULL DEFAULT 'OK' CHECK (status_code IN ('UNSET', 'OK', 'ERROR')),
    start_time_ns BIGINT NOT NULL,
    end_time_ns   BIGINT NOT NULL,
    duration_ms   DOUBLE PRECISION NOT NULL,
    attributes    JSONB NOT NULL DEFAULT '{}'::jsonb,
    ingested_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_spans_tenant_trace_start
    ON telemetry_spans (tenant_id, trace_id, start_time_ns DESC);

-- Partial index accelerates incident triage over error traces without indexing healthy traffic.
CREATE INDEX IF NOT EXISTS idx_spans_errors
    ON telemetry_spans (tenant_id, service_name, start_time_ns DESC)
    WHERE status_code = 'ERROR';

CREATE TABLE IF NOT EXISTS telemetry_metrics (
    id          BIGSERIAL PRIMARY KEY,
    tenant_id   TEXT NOT NULL,
    metric_name TEXT NOT NULL,
    labels      JSONB NOT NULL DEFAULT '{}'::jsonb,
    value       DOUBLE PRECISION NOT NULL,
    time_ns     BIGINT NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_metrics_tenant_name_time
    ON telemetry_metrics (tenant_id, metric_name, time_ns DESC);

-- Enforce strict tenant isolation even for table owners.
ALTER TABLE telemetry_spans ENABLE ROW LEVEL SECURITY;
ALTER TABLE telemetry_spans FORCE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS telemetry_spans_tenant_isolation ON telemetry_spans;
CREATE POLICY telemetry_spans_tenant_isolation ON telemetry_spans
    USING (tenant_id = current_setting('app.tenant_id', true))
    WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

ALTER TABLE telemetry_metrics ENABLE ROW LEVEL SECURITY;
ALTER TABLE telemetry_metrics FORCE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS telemetry_metrics_tenant_isolation ON telemetry_metrics;
CREATE POLICY telemetry_metrics_tenant_isolation ON telemetry_metrics
    USING (tenant_id = current_setting('app.tenant_id', true))
    WITH CHECK (tenant_id = current_setting('app.tenant_id', true));
