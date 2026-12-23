-- Phase 3: Enterprise Memory Separation (Episodic, Architectural Decisions / ADR, Org Context) (#89)

CREATE TABLE IF NOT EXISTS episodic_memories (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    mission_id TEXT,
    actor_name TEXT,
    category TEXT NOT NULL DEFAULT 'mission'
        CHECK (category IN ('mission', 'incident', 'postmortem', 'remediation')),
    sensitivity_level TEXT NOT NULL DEFAULT 'medium'
        CHECK (sensitivity_level IN ('low', 'medium', 'high', 'critical')),
    domain TEXT NOT NULL DEFAULT 'general',
    title TEXT NOT NULL CHECK (length(trim(title)) > 0),
    summary TEXT NOT NULL CHECK (length(trim(summary)) > 0),
    root_cause TEXT,
    lessons_learned TEXT,
    tags JSONB NOT NULL DEFAULT '[]'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS architectural_decisions (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    adr_code TEXT NOT NULL UNIQUE CHECK (length(trim(adr_code)) > 0),
    title TEXT NOT NULL CHECK (length(trim(title)) > 0),
    status TEXT NOT NULL DEFAULT 'accepted'
        CHECK (status IN ('proposed', 'accepted', 'deprecated', 'superseded')),
    sensitivity_level TEXT NOT NULL DEFAULT 'medium'
        CHECK (sensitivity_level IN ('low', 'medium', 'high', 'critical')),
    domain TEXT NOT NULL DEFAULT 'architecture',
    context TEXT NOT NULL,
    decision TEXT NOT NULL,
    consequences TEXT,
    affected_services JSONB NOT NULL DEFAULT '[]'::jsonb,
    decided_by TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS org_context (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    key TEXT NOT NULL UNIQUE CHECK (length(trim(key)) > 0),
    category TEXT NOT NULL DEFAULT 'standard'
        CHECK (category IN ('standard', 'convention', 'sla', 'policy', 'team')),
    sensitivity_level TEXT NOT NULL DEFAULT 'low'
        CHECK (sensitivity_level IN ('low', 'medium', 'high', 'critical')),
    domain TEXT NOT NULL DEFAULT 'organization',
    title TEXT NOT NULL CHECK (length(trim(title)) > 0),
    content TEXT NOT NULL CHECK (length(trim(content)) > 0),
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    updated_by TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_episodic_memories_sensitivity_domain
    ON episodic_memories(sensitivity_level, domain, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_episodic_memories_mission_id
    ON episodic_memories(mission_id);
CREATE INDEX IF NOT EXISTS idx_adr_sensitivity_status
    ON architectural_decisions(sensitivity_level, status);
CREATE INDEX IF NOT EXISTS idx_org_context_category_sensitivity
    ON org_context(category, sensitivity_level);
