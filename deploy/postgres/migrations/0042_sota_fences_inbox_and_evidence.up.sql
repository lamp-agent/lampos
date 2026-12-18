BEGIN;
SET LOCAL lock_timeout = '5s';
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=41 FOR UPDATE) THEN
        RAISE EXCEPTION 'migration 0042 requires schema version 41';
    END IF;
END $$;

-- Keep the previous release eligible during this additive expansion.
ALTER TABLE lamp_schema_version ADD COLUMN IF NOT EXISTS min_binary_version integer NOT NULL DEFAULT 41;

CREATE TABLE session_write_fences (
    tenant_id text NOT NULL,
    user_id text NOT NULL,
    session_id text NOT NULL,
    holder_id text NOT NULL,
    fence_epoch bigint NOT NULL DEFAULT 1 CHECK (fence_epoch > 0),
    acquired_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    expires_at timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, user_id, session_id)
);
CREATE INDEX session_write_fences_expires ON session_write_fences(expires_at);

CREATE TABLE proactive_inbox_items (
    tenant_id text NOT NULL,
    user_id text NOT NULL,
    item_id text NOT NULL,
    session_id text NOT NULL DEFAULT '',
    source_run_id text NOT NULL,
    agent_id text NOT NULL,
    agent_version integer NOT NULL DEFAULT 1,
    title text NOT NULL,
    summary text NOT NULL,
    urgency text NOT NULL DEFAULT 'NORMAL' CHECK (urgency IN ('LOW','NORMAL','HIGH')),
    status text NOT NULL CHECK (status IN ('INFO_ONLY','PENDING_APPROVAL','APPROVED','DISMISSED','EXPIRED')),
    action_kind text NOT NULL DEFAULT '',
    target_connector text NOT NULL DEFAULT '',
    target_account_label text NOT NULL DEFAULT '',
    draft_payload jsonb NOT NULL DEFAULT '{}'::jsonb,
    source_events jsonb NOT NULL DEFAULT '[]'::jsonb,
    action_hash text NOT NULL DEFAULT '',
    approval_run_id text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    expires_at timestamptz,
    decided_at timestamptz,
    PRIMARY KEY (tenant_id, user_id, item_id)
);
CREATE INDEX proactive_inbox_items_status ON proactive_inbox_items(tenant_id, user_id, status, created_at DESC);

CREATE TABLE memory_evidence_anchors (
    tenant_id text NOT NULL,
    user_id text NOT NULL,
    evidence_id text NOT NULL,
    memory_id text NOT NULL DEFAULT '',
    modality text NOT NULL CHECK (modality IN ('document_page','image_region','audio_video_span','artifact_chunk')),
    artifact_uri text NOT NULL,
    mime_type text NOT NULL DEFAULT 'text/plain',
    title text NOT NULL DEFAULT '',
    page_number integer,
    bbox_json jsonb,
    start_ms bigint,
    end_ms bigint,
    quote_excerpt text NOT NULL DEFAULT '',
    content_sha256 text NOT NULL,
    forgotten_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, user_id, evidence_id)
);
CREATE INDEX memory_evidence_anchors_memory ON memory_evidence_anchors(tenant_id, user_id, memory_id);

UPDATE lamp_schema_version SET version=42 WHERE id=1 AND version=41;
COMMIT;
