-- Production PostgreSQL 16 schema for multi-tenant CDC Outbox Event Mesh
-- Enforces FORCE ROW LEVEL SECURITY, partial pending indexes, and idempotent inbox deduplication.

CREATE TABLE IF NOT EXISTS cdc_outbox (
    seq_id        BIGSERIAL PRIMARY KEY,
    event_id      TEXT NOT NULL UNIQUE,
    tenant_id     TEXT NOT NULL,
    topic         TEXT NOT NULL,
    schema_ver    INTEGER NOT NULL,
    partition_key TEXT NOT NULL,
    partition_id  INTEGER NOT NULL,
    payload       JSONB NOT NULL,
    status        TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'processing', 'published', 'retrying', 'dlq')),
    attempts      INTEGER NOT NULL DEFAULT 0,
    available_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_error    TEXT,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at  TIMESTAMPTZ
);

-- Partial index keeps relay polling fast even when millions of historical rows are published.
CREATE INDEX IF NOT EXISTS idx_cdc_outbox_pending
    ON cdc_outbox (partition_id, seq_id)
    WHERE status IN ('pending', 'retrying');

CREATE INDEX IF NOT EXISTS idx_cdc_outbox_tenant_seq
    ON cdc_outbox (tenant_id, seq_id);

CREATE TABLE IF NOT EXISTS cdc_consumer_offsets (
    consumer_group TEXT NOT NULL,
    partition_id   INTEGER NOT NULL,
    last_seq_id    BIGINT NOT NULL DEFAULT 0,
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (consumer_group, partition_id)
);

CREATE TABLE IF NOT EXISTS cdc_inbox_dedup (
    consumer_group TEXT NOT NULL,
    event_id       TEXT NOT NULL,
    tenant_id      TEXT NOT NULL,
    processed_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (consumer_group, event_id)
);

CREATE TABLE IF NOT EXISTS cdc_dlq (
    event_id       TEXT PRIMARY KEY,
    tenant_id      TEXT NOT NULL,
    topic          TEXT NOT NULL,
    schema_ver     INTEGER NOT NULL,
    partition_key  TEXT NOT NULL,
    partition_id   INTEGER NOT NULL,
    payload        JSONB NOT NULL,
    attempts       INTEGER NOT NULL,
    error_reason   TEXT NOT NULL,
    replayed_count INTEGER NOT NULL DEFAULT 0,
    failed_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Strict tenant isolation via FORCE ROW LEVEL SECURITY (applies even to table owner).
ALTER TABLE cdc_outbox ENABLE ROW LEVEL SECURITY;
ALTER TABLE cdc_outbox FORCE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS cdc_outbox_tenant_isolation ON cdc_outbox;
CREATE POLICY cdc_outbox_tenant_isolation ON cdc_outbox
    USING (tenant_id = current_setting('app.tenant_id', true))
    WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

ALTER TABLE cdc_inbox_dedup ENABLE ROW LEVEL SECURITY;
ALTER TABLE cdc_inbox_dedup FORCE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS cdc_inbox_tenant_isolation ON cdc_inbox_dedup;
CREATE POLICY cdc_inbox_tenant_isolation ON cdc_inbox_dedup
    USING (tenant_id = current_setting('app.tenant_id', true))
    WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

ALTER TABLE cdc_dlq ENABLE ROW LEVEL SECURITY;
ALTER TABLE cdc_dlq FORCE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS cdc_dlq_tenant_isolation ON cdc_dlq;
CREATE POLICY cdc_dlq_tenant_isolation ON cdc_dlq
    USING (tenant_id = current_setting('app.tenant_id', true))
    WITH CHECK (tenant_id = current_setting('app.tenant_id', true));
