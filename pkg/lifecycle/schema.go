package lifecycle

import (
	"context"
	"database/sql"
	"errors"
)

const PostgreSQLVersion = 41

var ErrSchemaUnavailable = errors.New("database schema watermark unavailable")
var ErrSchemaMismatch = errors.New("database schema differs from the binary")

// CheckSchema pins the database and projection to the release used by this binary.
// Resolve all sentinels in the current namespace, including isolated evaluation
// schemas whose search path also contains a populated public schema.
func CheckSchema(ctx context.Context, db interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, driver string) error {
	if driver != "postgres" {
		return errors.New("unsupported database schema")
	}
	// A NULL column requires only the named table. Keep these as explicit
	// pairs so adding a column never relies on updating a second row count.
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
), guards(rel, trigger_name) AS (VALUES
    ('memories','forget_memory_evidence'), ('owner_mcp_servers','guard_mcp_generation'),
    ('tenant_apps','fence_developer_app'),
    ('evolution_agent_suites','check_agent_suite_version'), ('evolution_agent_suites','immutable_agent_suites'),
    ('evolution_campaigns','pin_campaign_suite'), ('evolution_canary_enrollments','guard_enrollment_audience'),
    ('evolution_campaigns','pin_campaign_target'), ('sessions','pin_session_business'),
    ('agent_runs','enroll_canary_run'), ('agent_runs','enroll_business_run'),
    ('agent_runs','observe_business_turn'), ('run_stream_events','observe_business_feedback'),
    ('agent_eval_jobs','erasure_agent_eval_job')
), required_indexes(rel, index_name, require_unique) AS (VALUES
    ('tenant_apps','tenant_apps_developer_canary',true), ('agent_eval_jobs','agent_eval_jobs_active_owner',true),
    ('trigger_event_buffer','trigger_buffer_run',false),
    ('evolution_briefing_reviews','evolution_briefing_reviews_pkey',true),
    ('evolution_briefing_reviews','evolution_briefing_campaign',false),
    ('evolution_briefing_reviews','evolution_briefing_pending_errors',false)
), required_fks(rel, col, parent_rel, on_delete, deferred) AS (VALUES
    ('evolution_briefing_reviews','run_id','agent_runs','c',false),
    ('evolution_briefing_reviews','campaign_id','evolution_campaigns','c',false),
    ('trigger_event_buffer','run_id','agent_runs','a',true)
), local_tables AS (
    SELECT c.oid, c.relname
    FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
    WHERE n.nspname=current_schema() AND c.relkind='r'
)
SELECT m.version, NOT EXISTS (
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
FROM lamp_schema_version m WHERE m.id=1`
	var observed int
	var complete bool
	if err := db.QueryRowContext(ctx, query).Scan(&observed, &complete); err != nil {
		return ErrSchemaUnavailable
	}
	if observed != PostgreSQLVersion || !complete {
		return ErrSchemaMismatch
	}
	return nil
}
