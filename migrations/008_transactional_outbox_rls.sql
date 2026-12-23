-- Phase 3 Foundation (JZacharie/Mnemosyne#96 & #94):
-- Transactional Outbox (zero split-brain across PG/Qdrant/Memgraph/Redis),
-- Bi-Temporal Atomic Facts (Mem0 + Zep/Graphiti), Tenants, Mission Contracts,
-- Immutable Memory Audit Log, and PostgreSQL 18.7 Row-Level Security (RLS).

-- 1. Multi-Tenant Root
CREATE TABLE IF NOT EXISTS tenants (
    tenant_id        TEXT PRIMARY KEY CHECK (length(trim(tenant_id)) > 0),
    display_name     TEXT NOT NULL,
    default_policies JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO tenants (tenant_id, display_name)
VALUES ('section9', 'Section 9 — Agentic Software Factory')
ON CONFLICT (tenant_id) DO NOTHING;

-- 2. Amaraki Mission Contracts (Governance Anchor)
CREATE TABLE IF NOT EXISTS mission_contracts (
    mission_id       TEXT PRIMARY KEY CHECK (length(trim(mission_id)) > 0),
    tenant_id        TEXT NOT NULL DEFAULT 'section9' REFERENCES tenants(tenant_id),
    agent_id         TEXT NOT NULL,
    competency       TEXT NOT NULL,
    sensitivity      TEXT NOT NULL DEFAULT 'standard'
        CHECK (sensitivity IN ('public', 'standard', 'sensitive', 'confidential')),
    acl_roles        TEXT[] NOT NULL DEFAULT ARRAY['standard', 'public'],
    budget_cap_eur   NUMERIC(10,5) NOT NULL DEFAULT 0 CHECK (budget_cap_eur >= 0),
    skills_manifest  JSONB NOT NULL DEFAULT '[]'::jsonb,
    status           TEXT NOT NULL DEFAULT 'active'
        CHECK (status IN ('active', 'completed', 'failed', 'cancelled')),
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    closed_at        TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_mission_contracts_tenant_status
    ON mission_contracts (tenant_id, status, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_mission_contracts_acl
    ON mission_contracts USING GIN (acl_roles);

-- 3. Bi-Temporal Atomic Facts (Mem0 EAV + Zep/Graphiti non-destructive invalidation)
CREATE TABLE IF NOT EXISTS memory_facts (
    fact_id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id        TEXT NOT NULL DEFAULT 'section9' REFERENCES tenants(tenant_id),
    source_episode   BIGINT REFERENCES episodic_memories(id) ON DELETE SET NULL,
    subject_entity   TEXT NOT NULL CHECK (length(trim(subject_entity)) > 0),
    predicate        TEXT NOT NULL CHECK (length(trim(predicate)) > 0),
    object_value     TEXT NOT NULL CHECK (length(trim(object_value)) > 0),
    confidence       REAL NOT NULL DEFAULT 1.0 CHECK (confidence BETWEEN 0.0 AND 1.0),
    sensitivity      TEXT NOT NULL DEFAULT 'standard'
        CHECK (sensitivity IN ('public', 'standard', 'sensitive', 'confidential')),
    acl_roles        TEXT[] NOT NULL DEFAULT ARRAY['standard', 'public'],
    valid_from       TIMESTAMPTZ NOT NULL DEFAULT now(),
    valid_to         TIMESTAMPTZ,
    recorded_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    invalidated_at   TIMESTAMPTZ,
    superseded_by    UUID REFERENCES memory_facts(fact_id) ON DELETE SET NULL,
    schema_version   INT NOT NULL DEFAULT 1,
    version          INT NOT NULL DEFAULT 1,
    metadata         JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE INDEX IF NOT EXISTS idx_memory_facts_active
    ON memory_facts (tenant_id, subject_entity, predicate)
    WHERE valid_to IS NULL AND invalidated_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_memory_facts_acl
    ON memory_facts USING GIN (acl_roles);
CREATE INDEX IF NOT EXISTS idx_memory_facts_metadata
    ON memory_facts USING GIN (metadata);

-- 4. Transactional Outbox (Zero-Drift Projection -> Qdrant, Memgraph, Redis)
CREATE TABLE IF NOT EXISTS memory_outbox (
    outbox_id        BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id        TEXT NOT NULL DEFAULT 'section9',
    aggregate_type   TEXT NOT NULL
        CHECK (aggregate_type IN ('episode', 'fact', 'decision', 'org_context', 'acl')),
    aggregate_id     TEXT NOT NULL,
    event_type       TEXT NOT NULL
        CHECK (event_type IN ('upsert', 'invalidate', 'acl_changed')),
    idempotency_key  TEXT NOT NULL UNIQUE,
    payload          JSONB NOT NULL,
    status           TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'processing', 'done', 'retry', 'dead')),
    retry_count      INT NOT NULL DEFAULT 0,
    next_retry_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_error       TEXT,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    processed_at     TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_memory_outbox_pending
    ON memory_outbox (status, next_retry_at)
    WHERE status IN ('pending', 'retry');

-- 5. Append-Only Memory Audit Log
CREATE TABLE IF NOT EXISTS memory_audit_log (
    audit_id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id        TEXT NOT NULL DEFAULT 'section9',
    mission_id       TEXT NOT NULL,
    agent_id         TEXT NOT NULL,
    action           TEXT NOT NULL
        CHECK (action IN ('read', 'write', 'invalidate', 'acl_denied')),
    memory_tier      TEXT NOT NULL
        CHECK (memory_tier IN ('working', 'episodic', 'semantic', 'decisional', 'procedural')),
    acl_scope        TEXT NOT NULL,
    hits_returned    INT NOT NULL DEFAULT 0,
    latency_ms       INT,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_memory_audit_mission
    ON memory_audit_log (mission_id, created_at DESC);

CREATE OR REPLACE FUNCTION prevent_memory_audit_log_mutation()
RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION 'memory_audit_log is append-only: % operations are forbidden', TG_OP
        USING ERRCODE = 'restrict_violation';
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_memory_audit_log_immutable ON memory_audit_log;
CREATE TRIGGER trg_memory_audit_log_immutable
    BEFORE UPDATE OR DELETE ON memory_audit_log
    FOR EACH ROW
    EXECUTE FUNCTION prevent_memory_audit_log_mutation();

-- 6. PostgreSQL Row-Level Security (RLS) on memory_facts
-- Active when session sets: SET LOCAL s9.tenant_id = 'section9'; SET LOCAL s9.acl_roles = 'standard,public';
ALTER TABLE memory_facts ENABLE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS s9_facts_acl_isolation ON memory_facts;
CREATE POLICY s9_facts_acl_isolation ON memory_facts
    USING (
        current_setting('s9.acl_roles', true) IS NULL
        OR (
            tenant_id = COALESCE(NULLIF(current_setting('s9.tenant_id', true), ''), 'section9')
            AND acl_roles && string_to_array(current_setting('s9.acl_roles', true), ',')
        )
    );
