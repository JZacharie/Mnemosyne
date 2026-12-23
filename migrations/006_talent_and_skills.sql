-- Phase 2: Talent Broker — Decoupling Competencies, Versioned Skills & Mission Contracts (#87)

CREATE TABLE IF NOT EXISTS competencies (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    slug TEXT NOT NULL UNIQUE CHECK (length(trim(slug)) > 0),
    name TEXT NOT NULL CHECK (length(trim(name)) > 0),
    domain TEXT NOT NULL DEFAULT 'general',
    description TEXT,
    default_sensitivity_level TEXT NOT NULL DEFAULT 'medium'
        CHECK (default_sensitivity_level IN ('low', 'medium', 'high', 'critical')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS actor_competencies (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    actor_id BIGINT NOT NULL REFERENCES operational_actors(id) ON DELETE CASCADE,
    competency_id BIGINT NOT NULL REFERENCES competencies(id) ON DELETE CASCADE,
    proficiency_score DOUBLE PRECISION NOT NULL DEFAULT 50.0
        CHECK (proficiency_score >= 0.0 AND proficiency_score <= 100.0),
    missions_count BIGINT NOT NULL DEFAULT 0 CHECK (missions_count >= 0),
    success_count BIGINT NOT NULL DEFAULT 0 CHECK (success_count >= 0),
    last_evaluated_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (actor_id, competency_id)
);

CREATE TABLE IF NOT EXISTS skills (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    slug TEXT NOT NULL CHECK (length(trim(slug)) > 0),
    version TEXT NOT NULL CHECK (length(trim(version)) > 0),
    kind TEXT NOT NULL CHECK (kind IN ('mcp', 'script', 'runbook', 'linter', 'prompt')),
    name TEXT NOT NULL CHECK (length(trim(name)) > 0),
    description TEXT,
    source_uri TEXT,
    checksum TEXT,
    required_sensitivity_max TEXT NOT NULL DEFAULT 'critical'
        CHECK (required_sensitivity_max IN ('low', 'medium', 'high', 'critical')),
    config_template JSONB NOT NULL DEFAULT '{}'::jsonb,
    status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'deprecated')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (slug, version)
);

CREATE TABLE IF NOT EXISTS mission_contracts (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    mission_id TEXT NOT NULL UNIQUE CHECK (length(trim(mission_id)) > 0),
    actor_id BIGINT REFERENCES operational_actors(id) ON DELETE SET NULL,
    competency_id BIGINT REFERENCES competencies(id) ON DELETE SET NULL,
    title TEXT NOT NULL CHECK (length(trim(title)) > 0),
    sensitivity_level TEXT NOT NULL DEFAULT 'medium'
        CHECK (sensitivity_level IN ('low', 'medium', 'high', 'critical')),
    execution_namespace TEXT NOT NULL DEFAULT 's9-squad-standard'
        CHECK (execution_namespace IN ('s9-squad-standard', 's9-squad-sensitive')),
    injected_skills JSONB NOT NULL DEFAULT '[]'::jsonb,
    allowed_mcps JSONB NOT NULL DEFAULT '[]'::jsonb,
    applied_rule_ids JSONB NOT NULL DEFAULT '[]'::jsonb,
    budget_usd DOUBLE PRECISION CHECK (budget_usd IS NULL OR budget_usd >= 0.0),
    status TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'active', 'completed', 'failed', 'cancelled')),
    evaluation_score DOUBLE PRECISION
        CHECK (evaluation_score IS NULL OR (evaluation_score >= 0.0 AND evaluation_score <= 100.0)),
    created_by TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_competencies_domain ON competencies(domain);
CREATE INDEX IF NOT EXISTS idx_actor_competencies_competency_score
    ON actor_competencies(competency_id, proficiency_score DESC);
CREATE INDEX IF NOT EXISTS idx_skills_slug_status ON skills(slug, status);
CREATE INDEX IF NOT EXISTS idx_skills_kind ON skills(kind);
CREATE INDEX IF NOT EXISTS idx_mission_contracts_status ON mission_contracts(status);
CREATE INDEX IF NOT EXISTS idx_mission_contracts_actor_id ON mission_contracts(actor_id);
CREATE INDEX IF NOT EXISTS idx_mission_contracts_sensitivity ON mission_contracts(sensitivity_level);
