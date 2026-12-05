-- AI-DLC Lifecycle Persistence & Immutable Audit Trail (#68)

CREATE TABLE IF NOT EXISTS aidlc_workflows (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name TEXT NOT NULL CHECK (length(trim(name)) > 0),
    description TEXT,
    current_phase TEXT NOT NULL DEFAULT 'initialization'
        CHECK (current_phase IN ('initialization', 'ideation', 'inception', 'construction', 'operations')),
    status TEXT NOT NULL DEFAULT 'active'
        CHECK (status IN ('active', 'paused', 'completed', 'failed', 'cancelled')),
    shared_context JSONB NOT NULL DEFAULT '{}'::jsonb,
    target_repo TEXT,
    created_by TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS aidlc_units (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    workflow_id BIGINT NOT NULL REFERENCES aidlc_workflows(id) ON DELETE CASCADE,
    name TEXT NOT NULL CHECK (length(trim(name)) > 0),
    description TEXT,
    unit_type TEXT NOT NULL DEFAULT 'unit_of_work'
        CHECK (unit_type IN ('unit_of_work', 'bolt')),
    status TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'in_progress', 'in_review', 'completed', 'blocked', 'failed')),
    acceptance_criteria JSONB NOT NULL DEFAULT '[]'::jsonb,
    artifacts JSONB NOT NULL DEFAULT '[]'::jsonb,
    assigned_actor TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS aidlc_audit_trail (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    workflow_id BIGINT NOT NULL REFERENCES aidlc_workflows(id) ON DELETE RESTRICT,
    unit_id BIGINT REFERENCES aidlc_units(id) ON DELETE RESTRICT,
    actor_name TEXT NOT NULL CHECK (length(trim(actor_name)) > 0),
    phase TEXT NOT NULL
        CHECK (phase IN ('initialization', 'ideation', 'inception', 'construction', 'operations')),
    event_type TEXT NOT NULL CHECK (length(trim(event_type)) > 0),
    prompt_hash TEXT,
    decision TEXT,
    approved_by TEXT,
    trace_id TEXT,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_aidlc_workflows_status ON aidlc_workflows(status);
CREATE INDEX IF NOT EXISTS idx_aidlc_workflows_current_phase ON aidlc_workflows(current_phase);
CREATE INDEX IF NOT EXISTS idx_aidlc_workflows_target_repo ON aidlc_workflows(target_repo);

CREATE INDEX IF NOT EXISTS idx_aidlc_units_workflow_id ON aidlc_units(workflow_id);
CREATE INDEX IF NOT EXISTS idx_aidlc_units_status ON aidlc_units(status);

CREATE INDEX IF NOT EXISTS idx_aidlc_audit_trail_workflow_id ON aidlc_audit_trail(workflow_id);
CREATE INDEX IF NOT EXISTS idx_aidlc_audit_trail_unit_id ON aidlc_audit_trail(unit_id);
CREATE INDEX IF NOT EXISTS idx_aidlc_audit_trail_actor_name ON aidlc_audit_trail(actor_name);
CREATE INDEX IF NOT EXISTS idx_aidlc_audit_trail_phase ON aidlc_audit_trail(phase);
CREATE INDEX IF NOT EXISTS idx_aidlc_audit_trail_event_type ON aidlc_audit_trail(event_type);
CREATE INDEX IF NOT EXISTS idx_aidlc_audit_trail_trace_id ON aidlc_audit_trail(trace_id);

-- Enforce strict append-only immutability on aidlc_audit_trail
CREATE OR REPLACE FUNCTION prevent_aidlc_audit_trail_mutation()
RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION 'aidlc_audit_trail is append-only: % operations are forbidden', TG_OP
        USING ERRCODE = 'restrict_violation';
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_aidlc_audit_trail_immutable ON aidlc_audit_trail;
CREATE TRIGGER trg_aidlc_audit_trail_immutable
    BEFORE UPDATE OR DELETE ON aidlc_audit_trail
    FOR EACH ROW
    EXECUTE FUNCTION prevent_aidlc_audit_trail_mutation();

DROP TRIGGER IF EXISTS trg_aidlc_audit_trail_no_truncate ON aidlc_audit_trail;
CREATE TRIGGER trg_aidlc_audit_trail_no_truncate
    BEFORE TRUNCATE ON aidlc_audit_trail
    FOR EACH STATEMENT
    EXECUTE FUNCTION prevent_aidlc_audit_trail_mutation();
