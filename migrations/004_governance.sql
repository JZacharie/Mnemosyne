-- Wave 1: Strategic Memory & Governance tables (#60)

CREATE TABLE IF NOT EXISTS operational_actors (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    actor_type TEXT NOT NULL CHECK (actor_type IN ('agent', 'orchestrator', 'gateway', 'monitor', 'sonde')),
    url TEXT,
    status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'inactive', 'degraded')),
    version TEXT,
    sensitivity_level TEXT NOT NULL DEFAULT 'medium' CHECK (sensitivity_level IN ('low', 'medium', 'high', 'critical')),
    capabilities JSONB NOT NULL DEFAULT '[]'::jsonb,
    registered_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS business_rules (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    description TEXT,
    rule_type TEXT NOT NULL,
    conditions JSONB NOT NULL DEFAULT '{}'::jsonb,
    status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'inactive', 'deprecated')),
    issued_by TEXT,
    issued_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS functional_capabilities (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    actor_id BIGINT NOT NULL REFERENCES operational_actors(id) ON DELETE CASCADE,
    capability_name TEXT NOT NULL,
    description TEXT,
    parameters JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (actor_id, capability_name)
);

CREATE TABLE IF NOT EXISTS evolution_decisions (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    decision_type TEXT NOT NULL CHECK (decision_type IN ('create_agent', 'upgrade_agent', 'deprecate_agent', 'add_capability', 'remove_capability', 'SIT', 'routing_change')),
    actor_id BIGINT REFERENCES operational_actors(id),
    description TEXT NOT NULL,
    rationale TEXT,
    wave TEXT,
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'approved', 'rejected', 'executed')),
    decided_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    decided_by TEXT
);

CREATE INDEX IF NOT EXISTS idx_operational_actors_status ON operational_actors(status);
CREATE INDEX IF NOT EXISTS idx_operational_actors_actor_type ON operational_actors(actor_type);
CREATE INDEX IF NOT EXISTS idx_functional_capabilities_actor_id ON functional_capabilities(actor_id);
CREATE INDEX IF NOT EXISTS idx_evolution_decisions_actor_id ON evolution_decisions(actor_id);
CREATE INDEX IF NOT EXISTS idx_evolution_decisions_wave ON evolution_decisions(wave);
