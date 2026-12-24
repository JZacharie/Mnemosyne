-- Private xpool Documents RAG Index State & Signed HTTPS Share Links (JZacharie/Mnemosyne#98)
-- Strictly confidential (acl_roles = ['private_documents', 'owner']), 0% Cloud exfiltration.

CREATE TABLE IF NOT EXISTS private_doc_index_state (
    doc_id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id        TEXT NOT NULL DEFAULT 'section9' REFERENCES tenants(tenant_id),
    rel_path         TEXT NOT NULL UNIQUE CHECK (length(trim(rel_path)) > 0),
    file_name        TEXT NOT NULL,
    folder_path      TEXT NOT NULL DEFAULT '',
    extension        TEXT NOT NULL DEFAULT '',
    size_bytes       BIGINT NOT NULL CHECK (size_bytes >= 0),
    mtime            TIMESTAMPTZ NOT NULL,
    sha256           TEXT NOT NULL,
    status           TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'indexing', 'indexed', 'error', 'deleted')),
    error_reason     TEXT,
    chunk_count      INT NOT NULL DEFAULT 0,
    sensitivity      TEXT NOT NULL DEFAULT 'confidential'
        CHECK (sensitivity IN ('confidential', 'sensitive')),
    acl_roles        TEXT[] NOT NULL DEFAULT ARRAY['private_documents', 'owner'],
    is_active        BOOLEAN NOT NULL DEFAULT TRUE,
    last_indexed_at  TIMESTAMPTZ,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_private_docs_status
    ON private_doc_index_state (status, updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_private_docs_folder_ext
    ON private_doc_index_state (folder_path, extension)
    WHERE is_active = TRUE;
CREATE INDEX IF NOT EXISTS idx_private_docs_acl
    ON private_doc_index_state USING GIN (acl_roles);

-- Signed Temporary HTTPS Share Links (no raw NAS path exposure, immutable audit)
CREATE TABLE IF NOT EXISTS private_doc_share_links (
    share_id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id        TEXT NOT NULL DEFAULT 'section9' REFERENCES tenants(tenant_id),
    doc_id           UUID NOT NULL REFERENCES private_doc_index_state(doc_id) ON DELETE CASCADE,
    token_hash       TEXT NOT NULL UNIQUE,
    created_by       TEXT NOT NULL,
    expires_at       TIMESTAMPTZ NOT NULL,
    max_downloads    INT NOT NULL DEFAULT 5 CHECK (max_downloads > 0),
    download_count   INT NOT NULL DEFAULT 0 CHECK (download_count >= 0),
    password_hash    TEXT,
    revoked_at       TIMESTAMPTZ,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_private_doc_shares_doc
    ON private_doc_share_links (doc_id, expires_at DESC);

-- PostgreSQL Row-Level Security (RLS) on private_doc_index_state
ALTER TABLE private_doc_index_state ENABLE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS s9_private_docs_acl_isolation ON private_doc_index_state;
CREATE POLICY s9_private_docs_acl_isolation ON private_doc_index_state
    USING (
        current_setting('s9.acl_roles', true) IS NULL
        OR (
            tenant_id = COALESCE(NULLIF(current_setting('s9.tenant_id', true), ''), 'section9')
            AND acl_roles && string_to_array(current_setting('s9.acl_roles', true), ',')
        )
    );
