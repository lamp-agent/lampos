package lifecycle

import (
	"context"
	"database/sql"
	"errors"
)

const PostgreSQLVersion = 45

var ErrSchemaUnavailable = errors.New("database schema watermark unavailable")
var ErrSchemaMismatch = errors.New("database schema differs from the binary")

type schemaQuerier interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

// CheckSchema verifies this binary's schema requirements, including when an
// additive migration has advanced the database during a rolling deployment.
func CheckSchema(ctx context.Context, db schemaQuerier, driver string) error {
	return CheckSchemaVersion(ctx, db, driver, PostgreSQLVersion)
}

// CheckSchemaVersion checks the compatibility window and the catalog objects
// required by the specified release. Only releases with known sentinels can
// be checked. Resolve every object locally even when public is on search_path.
func CheckSchemaVersion(ctx context.Context, db schemaQuerier, driver string, binaryVersion int) error {
	if driver != "postgres" {
		return errors.New("unsupported database schema")
	}
	if binaryVersion < 41 || binaryVersion > PostgreSQLVersion {
		return ErrSchemaMismatch
	}
	// A NULL column requires only the named table. Keep these as explicit
	// pairs so adding a column never relies on updating a second row count.
	// Read the floor through the row's JSON representation so older schemas
	// without that column still report a mismatch instead of a query error.
	const query = `WITH required(rel, col) AS (VALUES
    ('lamp_schema_version','version'), ('sessions',NULL), ('agent_versions',NULL),
    ('platform_agent_releases',NULL), ('evolution_canary_enrollments','business_app_id'),
    ('drill_compartments',NULL), ('drill_webhook_receipts',NULL), ('drill_intercepted_calls',NULL),
    ('stream_archive_watermarks',NULL), ('stream_archive_cursor_blocks',NULL),
    ('organizations',NULL), ('org_memberships',NULL), ('oidc_identities',NULL),
    ('memory_entity_vectors',NULL), ('memory_entities','normalized_aliases'),
    ('memories','forgotten_at'), ('memory_edges','forgotten_at'), ('users','memory_forget_gen'),
    ('owner_mcp_servers','generation'), ('user_oauth_connections','mcp_binding'),
    ('triggers','snapshot'), ('trigger_event_buffer','run_id'), ('trigger_event_buffer','batch_size'),
    ('tenant_apps','developer_managed'), ('tenant_apps','developer_user_id'),
    ('tenant_apps','developer_agent_id'), ('tenant_apps','developer_canary_enabled'),
    ('developer_app_key_history','key_fingerprint'),
    ('evolution_agent_suites','digest'), ('evolution_agent_suites','cases'),
    ('evolution_agent_suites','canary_eligible'),
    ('evolution_campaigns','suite_version'), ('evolution_campaigns','business_app_id'),
    ('evolution_campaigns','business_feedback_count'),
    ('evolution_business_runs','business_app_id'), ('evolution_business_runs','consumed_at'),
    ('evolution_briefing_reviews','run_id'), ('evolution_briefing_reviews','business_app_id'),
    ('evolution_briefing_reviews','agent_version'), ('evolution_briefing_reviews','campaign_id'),
    ('evolution_briefing_reviews','actual_decision'), ('evolution_briefing_reviews','expected_decision'),
    ('evolution_briefing_reviews','reviewed_at'), ('evolution_briefing_reviews','consumed_at'),
    ('agent_eval_jobs','agent_version'), ('agent_eval_jobs','suite_version'),
    ('agent_eval_jobs','suite_sha256'), ('agent_eval_jobs','case_results'),
    ('agent_eval_jobs','lease_epoch')
    UNION ALL
    SELECT * FROM (VALUES
        ('lamp_schema_version','min_binary_version'),
        ('session_write_fences','tenant_id'), ('session_write_fences','user_id'),
        ('session_write_fences','session_id'), ('session_write_fences','holder_id'),
        ('session_write_fences','fence_epoch'), ('session_write_fences','acquired_at'),
        ('session_write_fences','expires_at'),
        ('proactive_inbox_items','tenant_id'), ('proactive_inbox_items','user_id'),
        ('proactive_inbox_items','item_id'), ('proactive_inbox_items','session_id'),
        ('proactive_inbox_items','source_run_id'), ('proactive_inbox_items','agent_id'),
        ('proactive_inbox_items','agent_version'), ('proactive_inbox_items','title'),
        ('proactive_inbox_items','summary'), ('proactive_inbox_items','urgency'),
        ('proactive_inbox_items','status'), ('proactive_inbox_items','action_kind'),
        ('proactive_inbox_items','target_connector'), ('proactive_inbox_items','target_account_label'),
        ('proactive_inbox_items','draft_payload'), ('proactive_inbox_items','source_events'),
        ('proactive_inbox_items','action_hash'), ('proactive_inbox_items','approval_run_id'),
        ('proactive_inbox_items','created_at'), ('proactive_inbox_items','expires_at'),
        ('proactive_inbox_items','decided_at'),
        ('memory_evidence_anchors','tenant_id'), ('memory_evidence_anchors','user_id'),
        ('memory_evidence_anchors','evidence_id'), ('memory_evidence_anchors','memory_id'),
        ('memory_evidence_anchors','modality'), ('memory_evidence_anchors','artifact_uri'),
        ('memory_evidence_anchors','mime_type'), ('memory_evidence_anchors','title'),
        ('memory_evidence_anchors','page_number'), ('memory_evidence_anchors','bbox_json'),
        ('memory_evidence_anchors','start_ms'), ('memory_evidence_anchors','end_ms'),
        ('memory_evidence_anchors','quote_excerpt'), ('memory_evidence_anchors','content_sha256'),
        ('memory_evidence_anchors','forgotten_at'), ('memory_evidence_anchors','created_at')
    ) v42 WHERE $1 >= 42
    UNION ALL
    SELECT * FROM (VALUES
        ('evolution_campaigns','enrollment_closed_at'), ('agent_runs','canary_baseline_epoch')
    ) v43 WHERE $1 >= 43
), guards(rel, trigger_name) AS (VALUES
    ('memories','forget_memory_evidence'), ('owner_mcp_servers','guard_mcp_generation'),
    ('tenant_apps','fence_developer_app'),
    ('evolution_agent_suites','check_agent_suite_version'), ('evolution_agent_suites','immutable_agent_suites'),
    ('evolution_campaigns','pin_campaign_suite'), ('evolution_canary_enrollments','guard_enrollment_audience'),
    ('evolution_campaigns','pin_campaign_target'), ('sessions','pin_session_business'),
    ('agent_runs','enroll_canary_run'), ('agent_runs','enroll_business_run'),
    ('agent_runs','observe_business_turn'), ('run_stream_events','observe_business_feedback'),
    ('agent_eval_jobs','erasure_agent_eval_job')
    UNION ALL
    SELECT * FROM (VALUES
        ('sessions','pin_session_drain'), ('agent_runs','route_draining_turn'),
        ('evolution_canary_enrollments','guard_closed_enrollment'),
        ('evolution_briefing_reviews','guard_closed_briefing'), ('evolution_campaigns','guard_drain_deadline')
    ) v43 WHERE $1 >= 43
), required_indexes(rel, index_name, require_unique) AS (VALUES
    ('tenant_apps','tenant_apps_developer_canary',true), ('agent_eval_jobs','agent_eval_jobs_active_owner',true),
    ('trigger_event_buffer','trigger_buffer_run',false),
    ('evolution_briefing_reviews','evolution_briefing_reviews_pkey',true),
    ('evolution_briefing_reviews','evolution_briefing_campaign',false),
    ('evolution_briefing_reviews','evolution_briefing_pending_errors',false)
    UNION ALL
    SELECT * FROM (VALUES
        ('session_write_fences','session_write_fences_expires',false),
        ('proactive_inbox_items','proactive_inbox_items_status',false),
        ('memory_evidence_anchors','memory_evidence_anchors_memory',false)
    ) v42 WHERE $1 >= 42
    UNION ALL
    SELECT 'evolution_campaigns','evolution_closed_winner',true WHERE $1 >= 43
), required_fks(rel, col, parent_rel, on_delete, deferred) AS (VALUES
    ('evolution_briefing_reviews','run_id','agent_runs','c',false),
    ('evolution_briefing_reviews','campaign_id','evolution_campaigns','c',false),
    ('trigger_event_buffer','run_id','agent_runs','a',true)
), local_tables AS (
    SELECT c.oid, c.relname
    FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
    WHERE n.nspname=current_schema() AND c.relkind='r'
)
SELECT m.version, COALESCE((pg_catalog.to_jsonb(m)->>'min_binary_version')::integer, m.version), NOT EXISTS (
    SELECT FROM required r
    WHERE NOT EXISTS (
        SELECT FROM local_tables c WHERE c.relname=r.rel
          AND (r.col IS NULL OR EXISTS (
              SELECT FROM pg_catalog.pg_attribute a
              WHERE a.attrelid=c.oid AND a.attname=r.col AND a.attnum>0 AND NOT a.attisdropped
          ))
    )
) AND NOT EXISTS (
    SELECT FROM guards g WHERE NOT EXISTS (
        SELECT FROM local_tables c JOIN pg_catalog.pg_trigger t ON t.tgrelid=c.oid
        WHERE c.relname=g.rel AND t.tgname=g.trigger_name AND t.tgenabled IN ('O','A')
    )
) AND NOT EXISTS (
    SELECT FROM required_indexes k WHERE NOT EXISTS (
        SELECT FROM local_tables c JOIN pg_catalog.pg_index i ON i.indrelid=c.oid
        JOIN pg_catalog.pg_class idx ON idx.oid=i.indexrelid
        WHERE c.relname=k.rel AND idx.relname=k.index_name
          AND (NOT k.require_unique OR i.indisunique) AND i.indisvalid AND i.indisready
    )
) AND NOT EXISTS (
    -- Review rows cascade on owner erasure. Event receipts instead use
    -- the deferred admission FK and are erased before their owning runs.
    SELECT FROM required_fks r WHERE NOT EXISTS (
        SELECT FROM local_tables c JOIN pg_catalog.pg_constraint f ON f.conrelid=c.oid
        JOIN local_tables p ON p.oid=f.confrelid
        JOIN pg_catalog.pg_attribute a ON a.attrelid=c.oid AND f.conkey=ARRAY[a.attnum]
        JOIN pg_catalog.pg_attribute b ON b.attrelid=p.oid AND f.confkey=ARRAY[b.attnum]
        WHERE c.relname=r.rel AND p.relname=r.parent_rel
          AND a.attname=r.col AND b.attname='id' AND f.contype='f'
          AND f.confdeltype::text=r.on_delete AND f.convalidated
          AND f.condeferrable=r.deferred AND f.condeferred=r.deferred
    )
) AND EXISTS (
    -- A renamed 0040 consumption check still rejects incorrect content.
    -- Both validated checks must reference the new, optional verdict.
    SELECT FROM local_tables c JOIN pg_catalog.pg_attribute a ON a.attrelid=c.oid
    WHERE c.relname='evolution_briefing_reviews' AND a.attname='content_verdict'
      AND NOT a.attisdropped AND NOT a.attnotnull AND a.atttypid='pg_catalog.text'::regtype
      AND (SELECT count(*) FROM pg_catalog.pg_constraint k WHERE k.conrelid=c.oid
           AND k.contype='c' AND k.convalidated AND a.attnum=ANY(k.conkey)
           AND k.conname IN ('briefing_review_content_verdict','briefing_review_consumed_error'))=2
) AND pg_catalog.to_regprocedure(format('%I.lamp_business_agent_authorized(text,text,uuid)',current_schema())) IS NOT NULL
  AND pg_catalog.to_regprocedure(format('%I.lamp_business_canary_authorized(text,text,uuid)',current_schema())) IS NOT NULL
  AND pg_catalog.to_regprocedure(format('%I.lamp_canary_suite_eligible(uuid,text,integer)',current_schema())) IS NOT NULL
  AND pg_catalog.to_regprocedure(format('%I.lamp_suite_inputs_distinct(jsonb)',current_schema())) IS NOT NULL
  AND pg_catalog.to_regprocedure(format('%I.lamp_business_session_authorized(uuid)',current_schema())) IS NOT NULL
  AND ($1<43 OR (
      pg_catalog.to_regprocedure(format('%I.lamp_business_pin(uuid,text,text,integer,boolean)',current_schema())) IS NOT NULL
      AND pg_catalog.to_regprocedure(format('%I.lamp_trial_deadline(timestamptz,timestamptz,integer)',current_schema())) IS NOT NULL
      AND EXISTS (SELECT FROM local_tables c JOIN pg_catalog.pg_constraint k ON k.conrelid=c.oid
          WHERE c.relname='agent_runs' AND k.conname='canary_baseline_claim' AND k.contype='c')
  ))
  AND ($1<44 OR EXISTS (
      -- Nullable jsonb keeps the old trigger INSERT and UPDATE contract.
      -- The 0034 check has the same name but rejects the new snapshot.
      SELECT FROM local_tables c
      JOIN pg_catalog.pg_attribute a ON a.attrelid=c.oid
      JOIN pg_catalog.pg_constraint k ON k.conrelid=c.oid
      WHERE c.relname='triggers' AND a.attname='calendar_observation'
        AND a.attnum>0 AND NOT a.attisdropped AND NOT a.attnotnull
        AND a.atttypid='pg_catalog.jsonb'::regtype AND NOT a.atthasdef
        AND k.conname='trigger_personal_snapshot' AND k.contype='c'
        AND pg_catalog.strpos(pg_catalog.pg_get_constraintdef(k.oid), pg_catalog.quote_literal('google_calendar_prep')) > 0
        AND pg_catalog.strpos(pg_catalog.pg_get_constraintdef(k.oid), pg_catalog.quote_literal('prep_connection_id')) > 0
        AND pg_catalog.strpos(pg_catalog.pg_get_constraintdef(k.oid), pg_catalog.quote_literal('google_calendar_next_24h')) > 0
        AND pg_catalog.strpos(pg_catalog.pg_get_constraintdef(k.oid), pg_catalog.quote_literal('gmail_unread_counts')) > 0
  ))
  AND ($1<45 OR EXISTS (
        SELECT FROM pg_catalog.pg_index i
        JOIN pg_catalog.pg_class c ON c.oid=i.indexrelid
        JOIN pg_catalog.pg_am m ON m.oid=c.relam AND m.amname='btree'
        WHERE i.indrelid=pg_catalog.to_regclass(format('%I.evolution_campaigns',current_schema()))
          AND i.indexrelid=pg_catalog.to_regclass(format('%I.evolution_creator_history',current_schema()))
          AND NOT i.indisunique AND i.indnkeyatts=4 AND i.indnatts=4
          AND i.indpred IS NULL AND i.indexprs IS NULL AND i.indoption::text='0 0 3 3'
          AND i.indisvalid AND i.indisready AND i.indislive
          AND pg_catalog.pg_get_indexdef(i.indexrelid,1,true)='user_id'
          AND pg_catalog.pg_get_indexdef(i.indexrelid,2,true)='agent_id'
          AND pg_catalog.pg_get_indexdef(i.indexrelid,3,true)='created_at'
          AND pg_catalog.pg_get_indexdef(i.indexrelid,4,true)='id'
  ))
FROM lamp_schema_version m WHERE m.id=1`
	var observed, minimum int
	var complete bool
	if err := db.QueryRowContext(ctx, query, binaryVersion).Scan(&observed, &minimum, &complete); err != nil {
		return ErrSchemaUnavailable
	}
	if !schemaCompatible(binaryVersion, observed, minimum, complete) {
		return ErrSchemaMismatch
	}
	return nil
}

func schemaCompatible(binaryVersion, observed, minimum int, complete bool) bool {
	// A raised floor can narrow the rolling window. A stale floor must
	// never admit a binary more than one schema generation behind.
	return minimum <= binaryVersion && binaryVersion <= observed && binaryVersion >= observed-1 && complete
}
