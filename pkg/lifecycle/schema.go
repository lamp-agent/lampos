package lifecycle

import (
	"context"
	"database/sql"
	"errors"
)

const PostgreSQLVersion = 30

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
	const query = `SELECT m.version, (SELECT count(*) FROM pg_catalog.pg_class c
    JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
    WHERE n.nspname=current_schema() AND c.relkind='r' AND c.relname IN
      ('lamp_schema_version','sessions','agent_versions','platform_agent_releases','evolution_canary_enrollments','drill_compartments','drill_webhook_receipts','drill_intercepted_calls','stream_archive_watermarks','stream_archive_cursor_blocks','memory_entities','memory_edges',
       'organizations','org_memberships','oidc_identities','user_oauth_connections','owner_mcp_servers'))
    FROM lamp_schema_version m WHERE m.id=1`
	var observed, count int
	if err := db.QueryRowContext(ctx, query).Scan(&observed, &count); err != nil {
		return ErrSchemaUnavailable
	}
	if observed != PostgreSQLVersion || count != 17 {
		return ErrSchemaMismatch
	}
	return nil
}
