package gateway

import (
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/lamp-agent/lampos/pkg/lifecycle"
	"github.com/lamp-agent/lampos/pkg/pgpool"
)

func TestMemoryForgetMigrationProtectsLegacyRows(t *testing.T) {
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN")
	}
	db, err := sql.Open("postgres", agentFixturePostgresThrough(t, dsn, 30))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	apply := func(direction string) error {
		t.Helper()
		raw, err := os.ReadFile(filepath.Join("..", "deploy", "postgres", "migrations", "0031_memory_forget."+direction+".sql"))
		if err != nil {
			t.Fatal(err)
		}
		return pgpool.ApplyMigration(t.Context(), db, raw)
	}
	for _, direction := range []string{"up", "down"} {
		if err := apply(direction); err != nil {
			t.Fatal(err)
		}
	}
	_, err = db.ExecContext(t.Context(), `
 INSERT INTO users(tenant_id,subject) VALUES(sha256('legacy'::bytea),'legacy-memory');
 INSERT INTO dots(user_id) SELECT id FROM users WHERE subject='legacy-memory';
 INSERT INTO memories(id,dot_id,content,superseded_at,retraction_reason)
 SELECT gen_random_uuid(),id,'Forgotten',now(),NULL FROM dots;
 INSERT INTO memories(id,dot_id,content,superseded_at,superseded_by_id,retraction_reason)
 SELECT gen_random_uuid(),dot_id,content,now(),id,'duplicate' FROM memories;
 INSERT INTO memories(id,dot_id,content,superseded_at,retraction_reason)
 SELECT gen_random_uuid(),id,'Retracted',now(),'correction' FROM dots;
 INSERT INTO memory_entities(dot_id,scope,canonical_name,entity_type,normalized_name)
 SELECT id,'USER_GLOBAL',name,'language',key FROM dots CROSS JOIN (VALUES('C++','c'),('Rust','rust')) v(name,key);
 INSERT INTO memory_edges(dot_id,scope,source_entity_id,target_entity_id,relation,fact,source_memory_id)
 SELECT a.dot_id,'USER_GLOBAL',a.id,b.id,'implemented','Past details',m.id FROM memory_entities a
 JOIN memory_entities b USING(dot_id) JOIN memories m USING(dot_id)
 WHERE a.normalized_name='c' AND b.normalized_name='rust' AND m.content='Forgotten'`)
	if err != nil {
		t.Fatal(err)
	}
	if err := apply("up"); err != nil {
		t.Fatal(err)
	}
	var valid bool
	if err := db.QueryRowContext(t.Context(), `SELECT (SELECT count(*)=2 FROM memories WHERE forgotten_at IS NOT NULL)
 AND (SELECT count(*)=1 FROM memories WHERE forgotten_at IS NULL AND content='Retracted')
 AND (SELECT count(*)=2 FROM memory_edges WHERE forgotten_at IS NOT NULL AND invalidated_at IS NOT NULL)
 AND EXISTS (SELECT FROM memory_entities WHERE normalized_name='c++')`).Scan(&valid); err != nil || !valid {
		t.Fatalf("legacy tombstone backfill: %t %v", valid, err)
	}
	if err := apply("down"); err == nil {
		t.Fatal("downgrade would expose deleted facts")
	}
}

func TestCognitiveMemoryMigrationRoundTrip(t *testing.T) {
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN")
	}
	db, err := sql.Open("postgres", agentFixturePostgresThrough(t, dsn, 26))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := t.Context()
	apply := func(direction string) error {
		t.Helper()
		name := filepath.Join("..", "deploy", "postgres", "migrations", "0027_cognitive_graph_memory."+direction+".sql")
		body, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		return pgpool.ApplyMigration(ctx, db, body)
	}
	expect := func(query string) {
		t.Helper()
		var ok bool
		if err := db.QueryRowContext(ctx, query).Scan(&ok); err != nil || !ok {
			t.Fatalf("%s: ok=%t, err=%v", query, ok, err)
		}
	}
	exec := func(query string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	schema := func(version int) {
		t.Helper()
		var got int
		if err := db.QueryRowContext(ctx, `SELECT version FROM lamp_schema_version`).Scan(&got); err != nil || got != version {
			t.Fatalf("schema version %d, want %d: %v", got, version, err)
		}
		err := lifecycle.CheckSchema(ctx, db, "postgres")
		if version == lifecycle.PostgreSQLVersion && err != nil || version != lifecycle.PostgreSQLVersion && !errors.Is(err, lifecycle.ErrSchemaMismatch) {
			t.Fatalf("startup schema check for v%d: %v", version, err)
		}
	}
	schema(26)
	exec(`INSERT INTO users (tenant_id,subject) VALUES (sha256('test-tenant'::bytea),'migration-fixture')`)
	exec(`INSERT INTO dots (user_id) SELECT id FROM users WHERE subject='migration-fixture'`)
	exec(`INSERT INTO user_core_memory_blocks (user_id,content,token_count,version)
SELECT id,'legacy core',11,1 FROM users WHERE subject='migration-fixture'`)
	exec(`INSERT INTO memories (id,dot_id,content) SELECT gen_random_uuid(),id,'legacy fact' FROM dots`)
	if err := apply("up"); err != nil {
		t.Fatal(err)
	}
	schema(27)
	expect(`SELECT memory_kind='SEMANTIC' AND salience=1 AND access_count=0 AND last_accessed_at IS NULL
FROM memories WHERE content='legacy fact'`)
	exec(`UPDATE memories SET access_count=1,last_accessed_at=clock_timestamp()`)
	expect(`SELECT access_count=1 AND last_accessed_at IS NOT NULL FROM memories WHERE content='legacy fact'`)
	expect(`SELECT memory_gen=2 FROM users WHERE subject='migration-fixture'`)
	exec(`INSERT INTO memory_entities (dot_id,scope,canonical_name,entity_type,normalized_name)
SELECT id,'USER_GLOBAL','Entity','PERSON','entity' FROM dots`)
	expect(`SELECT memory_gen=3 FROM users WHERE subject='migration-fixture'`)
	exec(`UPDATE user_core_memory_blocks SET content=repeat('界',1365)||'x',token_count=4096`)
	if err := apply("down"); err == nil {
		t.Fatal("rollback accepted a core block above the v26 limit")
	}
	schema(27)
	expect(`SELECT octet_length(content)=4096 FROM user_core_memory_blocks`)
	exec(`UPDATE user_core_memory_blocks SET content='legacy core',token_count=11`)
	if err := apply("down"); err != nil {
		t.Fatal(err)
	}
	schema(26)
	expect(`SELECT to_regclass(format('%I.memory_entities',current_schema())) IS NULL
AND to_regclass(format('%I.memory_edges',current_schema())) IS NULL`)
	if err := apply("up"); err != nil {
		t.Fatal(err)
	}
	schema(27)
	expect(`SELECT content='legacy core' AND token_count=11 FROM user_core_memory_blocks`)
	expect(`SELECT memory_kind='SEMANTIC' AND salience=1 AND access_count=0 FROM memories WHERE content='legacy fact'`)

	// A graph without linked provenance is also cleaned by the Dot cascade.
	exec(`INSERT INTO memory_entities(dot_id,scope,canonical_name,entity_type,normalized_name)
SELECT id,'USER_GLOBAL',name,'PERSON',lower(name) FROM dots CROSS JOIN (VALUES ('Source'),('Target')) AS names(name)`)
	exec(`INSERT INTO memory_edges(dot_id,scope,source_entity_id,target_entity_id,relation,fact)
SELECT a.dot_id,'USER_GLOBAL',a.id,b.id,'knows','source knows target'
FROM memory_entities a JOIN memory_entities b USING(dot_id)
WHERE a.normalized_name='source' AND b.normalized_name='target'`)
	expect(`SELECT EXISTS(SELECT FROM memory_edges)`)
	exec(`DELETE FROM memories`)
	exec(`DELETE FROM dots`)
	expect(`SELECT NOT EXISTS(SELECT FROM memory_entities) AND NOT EXISTS(SELECT FROM memory_edges)`)
}
