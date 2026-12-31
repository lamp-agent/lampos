package archtest

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestPostgresMigrationSafety(t *testing.T) {
	root := filepath.Join("..", "..", "deploy", "postgres", "migrations")
	files, err := filepath.Glob(filepath.Join(root, "*.up.sql"))
	if err != nil || len(files) == 0 {
		t.Fatalf("cannot enumerate PostgreSQL migrations: %v", err)
	}
	name := regexp.MustCompile(`^([0-9]{4})_[a-z0-9_]+\.up\.sql$`)
	for i, file := range files {
		base := filepath.Base(file)
		m := name.FindStringSubmatch(base)
		if m == nil {
			t.Errorf("invalid migration name %s", base)
			continue
		}
		version, _ := strconv.Atoi(m[1])
		if version != i+1 {
			t.Errorf("%s: expected version %04d", base, i+1)
		}
		down := strings.TrimSuffix(file, ".up.sql") + ".down.sql"
		undo, err := os.ReadFile(down)
		if err != nil || len(strings.TrimSpace(string(undo))) == 0 {
			t.Errorf("%s: missing or empty rollback %s", base, filepath.Base(down))
		}
		sql, err := os.ReadFile(file)
		if err != nil || len(strings.TrimSpace(string(sql))) == 0 {
			t.Errorf("%s: missing or empty migration", base)
			continue
		}
		// The two directions must agree on the precise release fence. An old
		// or duplicated pair can leave a DB pinned between binary versions.
		if version >= 31 {
			if !advancesWatermark(string(sql), version-1, version) {
				t.Errorf("%s: expected guarded schema version %d -> %d", base, version-1, version)
			}
			if !advancesWatermark(string(undo), version, version-1) {
				t.Errorf("%s: expected guarded schema version %d -> %d", filepath.Base(down), version, version-1)
			}
		}
		for _, problem := range unsafePostgresDDL(version, string(sql)) {
			t.Errorf("%s: %s", base, problem)
		}
	}
	rollbacks, err := filepath.Glob(filepath.Join(root, "*.down.sql"))
	if err != nil || len(rollbacks) != len(files) {
		t.Errorf("expected exactly one rollback per migration, found %d for %d migrations", len(rollbacks), len(files))
	}
}

// The numbered files in this release use a single conditional UPDATE on
// the singleton version row. Ignore incidental references in comments or
// strings. The PostgreSQL rehearsal checks that the transition commits.
func advancesWatermark(sql string, from, to int) bool {
	text := strings.ToLower(ddlNoise.ReplaceAllString(sql, " "))
	text = strings.Join(strings.Fields(text), "")
	step := fmt.Sprintf("updatelamp_schema_versionsetversion=%dwhereid=1andversion=%d;", to, from)
	// 0042 introduced the binary floor. Later transitions must advance
	// both ends of the rolling window in the same conditional write.
	if max(from, to) >= 43 {
		const prefix = "altertablelamp_schema_versionaltercolumnmin_binary_versionsetdefault"
		if strings.Count(text, prefix) != 1 || !strings.Contains(text, prefix+strconv.Itoa(to-1)+";") {
			return false
		}
		step = fmt.Sprintf("updatelamp_schema_versionsetversion=%d,min_binary_version=%dwhereid=1andversion=%d;", to, to-1, from)
	}
	return strings.Count(text, "updatelamp_schema_version") == 1 && strings.Contains(text, step)
}

func TestPostgresComposeInitializesEveryMigration(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	script := filepath.Join(root, "deploy", "compose", "init-postgres.sh")
	dir := filepath.Join(root, "deploy", "postgres", "migrations")
	if _, err := os.Stat(script); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"docker-compose.yml", "deploy/docker-compose.infra.yml"} {
		t.Run(name, func(t *testing.T) {
			file := filepath.Join(root, name)
			data, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			var compose struct {
				Services struct {
					Postgres struct {
						Volumes []yaml.Node
					}
				}
			}
			if err := yaml.Unmarshal(data, &compose); err != nil {
				t.Fatal(err)
			}
			expected := map[string]string{
				"/docker-entrypoint-initdb.d/01-lamp.sh": script,
				"/lamp-migrations":                       dir,
			}
			for _, volume := range compose.Services.Postgres.Volumes {
				if volume.Kind == yaml.ScalarNode {
					if strings.HasSuffix(volume.Value, ":/var/lib/postgresql/data") {
						continue
					}
					t.Fatalf("unexpected postgres volume %s", volume.Value)
				}
				var mount struct {
					Source, Target, Type string
					ReadOnly             bool `yaml:"read_only"`
					Bind                 struct {
						Create *bool `yaml:"create_host_path"`
					}
				}
				if err := volume.Decode(&mount); err != nil {
					t.Fatal(err)
				}
				if mount.Type != "bind" || !mount.ReadOnly || mount.Bind.Create == nil || *mount.Bind.Create ||
					expected[mount.Target] != filepath.Join(filepath.Dir(file), mount.Source) {
					t.Fatalf("unexpected, duplicate or writable initializer %s -> %s", mount.Source, mount.Target)
				}
				delete(expected, mount.Target)
			}
			for _, missing := range expected {
				t.Errorf("missing PostgreSQL initializer %s", missing)
			}
		})
	}
	if runtime.GOOS == "windows" {
		return
	} // POSIX entrypoint runs on the Linux image.
	files, err := filepath.Glob(filepath.Join(dir, "*.up.sql"))
	if err != nil || len(files) == 0 {
		t.Fatal("missing migrations", err)
	}
	for i := range files {
		files[i] = filepath.Base(files[i])
	}
	// Stub the client only, so expansion order, quoted names, stop-on-error and
	// rollback exclusion are tested against the same script as an empty PGDATA.
	const shell = `
 psql() {
   [ "$#" -eq 9 ] && [ "$1 $2 $3 $4 $5 $6 $7 $8" = "-X -v ON_ERROR_STOP=1 -U lamp -d lamp -f" ] || return 2
   printf '%s\n' "$9"
   [ "$9" != "$FAIL_AT" ]
 }
 . "$1"`
	for _, failAt := range []string{"", files[0]} {
		cmd := exec.CommandContext(t.Context(), "sh", "-c", shell, "sh", script)
		cmd.Env = []string{"LAMP_MIGRATION_DIR=" + dir, "POSTGRES_DB=lamp", "POSTGRES_USER=lamp", "FAIL_AT=" + failAt}
		out, err := cmd.CombinedOutput()
		expected := files
		if failAt != "" {
			expected = files[:1]
		}
		if (err != nil) != (failAt != "") || !slices.Equal(strings.Fields(string(out)), expected) {
			t.Fatalf("migration execution (forced failure %q): %v\n%s", failAt, err, out)
		}
	}
}

const hotTable = `(?:\w+\s*\.\s*)?(agent_runs|outbox_events|trigger_firings|swarm_groups|sessions|session_events)\b`

var (
	ddlNoise        = regexp.MustCompile(`(?s)'(?:''|[^'])*'|/\*.*?\*/|--[^\n]*`)
	newTable        = regexp.MustCompile(`^create table ` + hotTable)
	blockingIndex   = regexp.MustCompile(`^create (?:unique )?index (?:if not exists )?(?:(\w+) )?on (?:only )?` + hotTable)
	alterHot        = regexp.MustCompile(`^alter table (?:if exists )?(?:only )?` + hotTable)
	rewriteColumn   = regexp.MustCompile(`\balter (?:column )?\w+ (?:type |set data type |set not null\b)`)
	addColumn       = regexp.MustCompile(`\badd (?:column )?(?:if not exists )?\w+ [^,]+`)
	volatileDefault = regexp.MustCompile(`\bdefault (?:pg_catalog\.)?(?:clock_timestamp|gen_random_uuid|random|nextval|uuid_generate_v4)\s*\(`)
	exclusiveHot    = regexp.MustCompile(`^(?:truncate (?:table )?|drop table (?:if exists )?|cluster |vacuum full |lock (?:table )?)(?:only )?` + hotTable)
)

// These indexes were built offline during the original bootstrap. Limit the
// exception to that migration and that exact index, never an entire version.
var bootstrapIndexes = map[string]bool{
	"2:agent_runs_active_session": true, "2:agent_runs_active_parent": true, "2:agent_runs_waiting_approval": true,
	"5:uk_agent_primary_session": true, "6:agent_runs_waiting_user_input": true,
	"7:sessions_idle_weave": true, "7:runs_timer_due": true,
	"7:agent_runs_active_session": true, "7:agent_runs_active_parent": true,
	"9:edge_session_target_lookup": true, "10:mission_owner_runs": true, "10:session_fork_children": true,
}

// This guard catches known blocking DDL, not arbitrary dynamic SQL. A table
// created by this migration has no live writers until the transaction commits.
func unsafePostgresDDL(version int, sql string) []string {
	var issues []string
	fresh := map[string]bool{}
	sql = strings.ToLower(strings.ReplaceAll(ddlNoise.ReplaceAllString(sql, " "), `"`, ""))
	for _, part := range strings.Split(sql, ";") {
		stmt := strings.Join(strings.Fields(part), " ")
		// The offline 0003 bootstrap serialized its timeline backfill.
		if version == 3 && stmt == "lock table session_events in share row exclusive mode" {
			continue
		}
		if m := newTable.FindStringSubmatch(stmt); m != nil {
			fresh[m[1]] = true
		}
		if m := blockingIndex.FindStringSubmatch(stmt); m != nil && m[1] != "concurrently" && !fresh[m[2]] && !bootstrapIndexes[fmt.Sprintf("%d:%s", version, m[1])] {
			issues = append(issues, "use CREATE INDEX CONCURRENTLY outside a transaction on "+m[2])
		}
		if m := alterHot.FindStringSubmatch(stmt); m != nil && !fresh[m[1]] {
			if rewriteColumn.MatchString(stmt) {
				issues = append(issues, "use staged backfill and validation to avoid rewriting or scanning "+m[1]+" under an exclusive lock")
			}
			for _, clause := range addColumn.FindAllString(stmt, -1) {
				column, _, _ := strings.Cut(clause, " check")
				if volatileDefault.MatchString(column) || (strings.Contains(column, " not null") && !strings.Contains(column, " default")) {
					issues = append(issues, "stage the new column and backfill "+m[1]+" separately")
				}
			}
		}
		if m := exclusiveHot.FindStringSubmatch(stmt); m != nil {
			issues = append(issues, "blocking maintenance on "+m[1])
		}
	}
	return issues
}

func TestPostgresDDLGuard(t *testing.T) {
	for _, pair := range [][2]int{{42, 43}, {43, 42}, {43, 44}, {44, 43}, {44, 45}, {45, 44}} {
		from, to := pair[0], pair[1]
		defaultFloor := fmt.Sprintf("ALTER TABLE lamp_schema_version ALTER COLUMN min_binary_version SET DEFAULT %d;", to-1)
		step := fmt.Sprintf("UPDATE lamp_schema_version SET version=%d,min_binary_version=%d WHERE id=1 AND version=%d;", to, to-1, from)
		if !advancesWatermark(defaultFloor+step, from, to) || advancesWatermark(step, from, to) ||
			advancesWatermark(strings.Replace(defaultFloor, "DEFAULT ", "DEFAULT 9", 1)+step, from, to) ||
			advancesWatermark(defaultFloor+strings.Replace(step, "binary_version=", "binary_version=9", 1), from, to) {
			t.Fatalf("unexpected binary floor check for %d -> %d", from, to)
		}
	}
	const step = "UPDATE lamp_schema_version SET version=39 WHERE id=1 AND version=38;"
	if !advancesWatermark(step, 38, 39) || advancesWatermark(step, 39, 38) ||
		advancesWatermark("-- "+step, 38, 39) || advancesWatermark(step+step, 38, 39) {
		t.Fatal("migration guard accepted a missing, misdirected or duplicate version transition")
	}
	for _, stmt := range []string{
		`CREATE UNIQUE INDEX IF NOT EXISTS ix ON public."agent_runs" (status)`,
		"CREATE INDEX ix /* note */ ON\n outbox_events(event_id)",
		`ALTER TABLE sessions ALTER COLUMN id TYPE text`,
		`ALTER TABLE ONLY session_events ALTER payload SET NOT NULL`,
		`ALTER TABLE trigger_firings ADD stamp timestamptz DEFAULT clock_timestamp()`,
		`ALTER TABLE agent_runs ADD COLUMN last_seen timestamptz NOT NULL`,
		`TRUNCATE TABLE swarm_groups`,
		`VACUUM FULL sessions`,
	} {
		if len(unsafePostgresDDL(26, stmt)) == 0 {
			t.Errorf("missed unsafe DDL %q", stmt)
		}
	}
	if problems := unsafePostgresDDL(26, `
		-- CREATE INDEX ignored ON agent_runs(id);
		SELECT 'a; ALTER TABLE sessions ALTER COLUMN id TYPE text;';
		CREATE INDEX CONCURRENTLY ix ON sessions(id);
		ALTER TABLE agent_runs SET (fillfactor=80);
		ALTER TABLE trigger_firings ADD COLUMN retries integer NOT NULL DEFAULT 0;
		CREATE TABLE swarm_groups (id integer); CREATE INDEX ix ON swarm_groups(id);
	`); len(problems) > 0 {
		t.Fatal(problems)
	}
}
