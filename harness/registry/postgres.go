package registry

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/api"
	_ "github.com/lib/pq"
)

// Postgres uses the same identity rows as the canonical session store.
type Postgres struct{ db *sql.DB }

func NewPostgres(db *sql.DB) *Postgres { return &Postgres{db: db} }

var _ Store = (*Postgres)(nil)

func registryPGError(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	var e interface{ SQLState() string }
	if errors.As(err, &e) {
		switch e.SQLState() {
		case "23505", "40001", "40P01":
			return fmt.Errorf("%w: agent registry write conflict (%s)", api.ErrConflict, e.SQLState())
		case "23503":
			return fmt.Errorf("%w: missing registry relation", ErrNotFound)
		case "23502", "23514", "22001", "22003", "22021", "22P02", "22P05":
			return fmt.Errorf("%w: registry invariant (%s)", api.ErrInvalid, e.SQLState())
		}
	}
	return err
}

func registryTenant(owner api.Scope) []byte {
	d := sha256.Sum256([]byte(owner.TenantID))
	return d[:]
}

const ownerQuery = `SELECT id FROM users WHERE tenant_id=$1 AND subject=$2`
const visibleDefinition = `d.status='ACTIVE' AND (d.visibility IN ('SYSTEM','PUBLIC_PLATFORM') OR (u.tenant_id=$1 AND (d.visibility='PUBLIC' OR u.subject=$2)))`

// A managed business tenant can execute only its creator's delegated Agent.
// Catalog reads, explicit installs and publishing still use visibleDefinition.
func executionDefinition(owner api.Scope, args []any) (string, []any) {
	app, ok := strings.CutPrefix(owner.TenantID, "app.")
	if !ok || app == "" {
		return visibleDefinition, args
	}
	// Bind the exact app key from authenticated scope. The SQL function
	// can use the primary key even for Agents with many applications.
	return fmt.Sprintf(`(`+visibleDefinition+` OR lamp_business_agent_authorized($%d,d.id,d.owner_user_id))`, len(args)+1), append(args, app)
}

const definitionColumns = `d.id, CASE WHEN d.visibility='PUBLIC_PLATFORM' THEN 'SYSTEM' ELSE COALESCE(u.subject,'') END, d.visibility, d.archetype, d.latest_version, d.status, d.created_at, d.updated_at`
const definitionFrom = ` FROM agent_definitions d LEFT JOIN users u ON u.id=d.owner_user_id `
const versionColumns = `agent_id, version, system_prompt, model_role_overrides, harness_defaults, tool_policy, mounted_skills, sandbox_policy, memory_policy, handoff_agent_ids, remote_tools, ifc_policy, block_unaligned, allowed_egress_domains,delegation_contract`

type queryRower interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func definitionFields(d *Definition) []any {
	return []any{&d.ID, &d.OwnerUserID, &d.Visibility, &d.Archetype, &d.LatestVersion, &d.Status, &d.CreatedAt, &d.UpdatedAt}
}

func (p *Postgres) List(ctx context.Context, owner api.Scope) ([]Definition, error) {
	if err := owner.Validate(); err != nil {
		return nil, err
	}
	rows, err := p.db.QueryContext(ctx, `SELECT `+definitionColumns+definitionFrom+` WHERE `+visibleDefinition+` ORDER BY d.id`, registryTenant(owner), owner.UserID)
	if err != nil {
		return nil, registryPGError(err)
	}
	defer rows.Close()
	out := []Definition{}
	for rows.Next() {
		var d Definition
		if err := rows.Scan(definitionFields(&d)...); err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

func (p *Postgres) Bindings(ctx context.Context, owner api.Scope) ([]Binding, error) {
	if err := owner.Validate(); err != nil {
		return nil, err
	}
	rows, err := p.db.QueryContext(ctx, `SELECT to_jsonb(b)`+definitionFrom+` JOIN user_agent_bindings b ON b.agent_id=d.id
        WHERE b.enabled AND b.user_id=(`+ownerQuery+`) AND `+visibleDefinition+` ORDER BY b.agent_id`, registryTenant(owner), owner.UserID)
	if err != nil {
		return nil, registryPGError(err)
	}
	defer rows.Close()
	out := []Binding{}
	for rows.Next() {
		var raw []byte
		var b Binding
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(raw, &b); err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

func querySnapshot(ctx context.Context, q queryRower, owner api.Scope, id string, version int, requireBinding bool) (Snapshot, error) {
	var s Snapshot
	if err := owner.Validate(); err != nil {
		return s, err
	}
	base, pin, parseErr := api.ParseAgentReference(id)
	if parseErr == nil && version >= 0 && api.IsSystemAgentID(base) {
		return pgPlatformSnapshot(ctx, q, owner, base, "", pin, version)
	}
	if !api.ValidAgentID(id) || version < 0 {
		return s, api.ErrInvalid
	}
	var rawVersion, rawBinding []byte
	visibility := visibleDefinition
	args := []any{registryTenant(owner), owner.UserID, id, requireBinding}
	if requireBinding {
		visibility, args = executionDefinition(owner, args)
	}
	// The version choice, binding override and visibility check share one MVCC snapshot.
	row := q.QueryRowContext(ctx, `SELECT `+definitionColumns+`, to_jsonb(v), to_jsonb(b)`+definitionFrom+`
        LEFT JOIN user_agent_bindings b ON b.user_id=(`+ownerQuery+`) AND b.agent_id=d.id AND b.enabled
        JOIN agent_versions v ON v.agent_id=d.id AND v.version=d.latest_version
        WHERE d.id=$3 AND `+visibility+` AND (NOT $4 OR b.user_id IS NOT NULL)`, args...)
	if err := row.Scan(append(definitionFields(&s.Definition), &rawVersion, &rawBinding)...); err != nil {
		return Snapshot{}, registryPGError(err)
	}
	if version != 0 && version != s.Definition.LatestVersion {
		return Snapshot{}, api.ErrConflict
	}
	if err := json.Unmarshal(rawVersion, &s.Version); err != nil {
		return Snapshot{}, err
	}
	if len(rawBinding) > 0 {
		if err := json.Unmarshal(rawBinding, &s.Binding); err != nil {
			return Snapshot{}, err
		}
	}
	return s, nil
}

func (p *Postgres) Get(ctx context.Context, owner api.Scope, id string, version int) (Snapshot, error) {
	return querySnapshot(ctx, p.db, owner, id, version, false)
}
func (p *Postgres) Resolve(ctx context.Context, owner api.Scope, id string, version int) (Snapshot, error) {
	return querySnapshot(ctx, p.db, owner, id, version, true)
}

func writePGVersion(ctx context.Context, tx *sql.Tx, id string, previous, n int, v Version) (Version, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return Version{}, err
	}
	if previous > 0 {
		changed, err := tx.ExecContext(ctx, "UPDATE agent_versions SET lifecycle_state='ARCHIVED' WHERE agent_id=$1 AND version=$2 AND lifecycle_state='ACTIVE'", id, previous)
		if err != nil {
			return Version{}, registryPGError(err)
		}
		if count, err := changed.RowsAffected(); err != nil || count != 1 {
			return Version{}, api.ErrConflict
		}
		if _, err = tx.ExecContext(ctx, "UPDATE agent_versions SET lifecycle_state='ARCHIVED',rolled_back=TRUE WHERE agent_id=$1 AND lifecycle_state='CANARY'", id); err != nil {
			return Version{}, registryPGError(err)
		}
	}
	err = tx.QueryRowContext(ctx, `INSERT INTO agent_versions (`+versionColumns+`,parent_version)
        SELECT $1,$2,j->>'system_prompt',j->'model_role_overrides',j->'harness_defaults',j->'tool_policy',
               j->'mounted_skills',j->>'sandbox_policy',j->>'memory_policy',j->'handoff_agent_ids',j->'remote_tools',
               j->>'ifc_policy',(j->>'block_unaligned')::boolean,j->'allowed_egress_domains',j->'delegation_contract',NULLIF($4::integer,0)
        FROM (SELECT $3::jsonb AS j) AS input RETURNING created_at`, id, n, string(b), previous).Scan(&v.CreatedAt)
	if err != nil {
		return Version{}, registryPGError(err)
	}
	if previous > 0 {
		_, err = tx.ExecContext(ctx, `UPDATE sessions s SET evolution_version=CASE WHEN (d.evolution_policy->>'enabled')::boolean THEN $2::int ELSE NULL END
           FROM agent_definitions d WHERE s.agent_id=$1 AND s.agent_id=d.id AND s.evolution_version IS NOT NULL`, id, n)
		if err != nil {
			return Version{}, registryPGError(err)
		}
	}
	v.AgentID = id
	v.Version = n
	return v, nil
}

func checkPGHandoffs(ctx context.Context, tx *sql.Tx, owner api.Scope, ids []string) error {
	for _, ref := range ids {
		snap, err := querySnapshot(ctx, tx, owner, ref, 0, false)
		if err != nil {
			return err
		}
		if snap.Definition.Archetype != TaskSpecialist {
			return ErrUnauthorizedForAgent
		}
	}
	return nil
}

func (p *Postgres) Create(ctx context.Context, owner api.Scope, d Definition, v Version) (Snapshot, error) {
	d, v, err := prepareCreate(owner, d, v)
	if err != nil {
		return Snapshot{}, err
	}
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return Snapshot{}, err
	}
	defer tx.Rollback()
	if err := checkPGHandoffs(ctx, tx, owner, v.HandoffAgentIDs); err != nil {
		return Snapshot{}, err
	}
	var userID string
	if err := tx.QueryRowContext(ctx, ownerQuery, registryTenant(owner), owner.UserID).Scan(&userID); err != nil {
		return Snapshot{}, registryPGError(err)
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO agent_definitions(id,owner_user_id,visibility,archetype,latest_version,status) VALUES($1,$2,$3,$4,1,'ACTIVE')`,
		d.ID, userID, d.Visibility, d.Archetype); err != nil {
		return Snapshot{}, registryPGError(err)
	}
	if _, err = writePGVersion(ctx, tx, d.ID, 0, 1, v); err != nil {
		return Snapshot{}, err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO user_agent_bindings(user_id,agent_id) VALUES($1,$2)`, userID, d.ID); err != nil {
		return Snapshot{}, registryPGError(err)
	}
	out, err := querySnapshot(ctx, tx, owner, d.ID, 1, true)
	if err != nil {
		return Snapshot{}, err
	}
	if err := tx.Commit(); err != nil {
		return Snapshot{}, registryPGError(err)
	}
	return out, nil
}

func (p *Postgres) Publish(ctx context.Context, owner api.Scope, id string, v Version, expected ...int) (Version, error) {
	if err := owner.Validate(); err != nil {
		return Version{}, err
	}
	if api.IsSystemAgentID(id) {
		return Version{}, ErrUnauthorizedForAgent
	}
	v, err := prepareVersion(id, v)
	if err != nil {
		return Version{}, err
	}
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return Version{}, err
	}
	defer tx.Rollback()
	var own bool
	var current int
	err = tx.QueryRowContext(ctx, `SELECT COALESCE(u.tenant_id=$1 AND u.subject=$2,false),d.latest_version`+definitionFrom+
		`WHERE d.id=$3 AND `+visibleDefinition+` FOR UPDATE OF d`, registryTenant(owner), owner.UserID, id).Scan(&own, &current)
	if err != nil {
		return Version{}, registryPGError(err)
	}
	if !own {
		return Version{}, ErrUnauthorizedForAgent
	}
	if err := checkExpectedVersion(current, expected); err != nil {
		return Version{}, err
	}
	if err := checkPGHandoffs(ctx, tx, owner, v.HandoffAgentIDs); err != nil {
		return Version{}, err
	}
	var number int
	if err = tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(version),0)+1 FROM agent_versions WHERE agent_id=$1", id).Scan(&number); err != nil {
		return Version{}, registryPGError(err)
	}
	next, err := writePGVersion(ctx, tx, id, current, number, v)
	if err != nil {
		return Version{}, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE agent_definitions SET latest_version=$2,updated_at=now() WHERE id=$1`, id, next.Version); err != nil {
		return Version{}, registryPGError(err)
	}
	if err := tx.Commit(); err != nil {
		return Version{}, registryPGError(err)
	}
	return next, nil
}

func (p *Postgres) Install(ctx context.Context, owner api.Scope, id string, o InstallOptions) (Binding, error) {
	return p.install(ctx, owner, id, o, false)
}

func (p *Postgres) EnsureInstalled(ctx context.Context, owner api.Scope, id string) (Binding, error) {
	return p.install(ctx, owner, id, InstallOptions{}, true)
}

func (p *Postgres) install(ctx context.Context, owner api.Scope, id string, o InstallOptions, onlyNew bool) (Binding, error) {
	if err := owner.Validate(); err != nil {
		return Binding{}, err
	}
	if err := validateInstall(id, o); err != nil {
		return Binding{}, err
	}
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return Binding{}, err
	}
	defer tx.Rollback()
	// Serialize the optimistic revision check with publication, including
	// retries that must preserve the user's existing persona and primary.
	var current int
	visibility := visibleDefinition
	args := []any{registryTenant(owner), owner.UserID, id}
	if onlyNew {
		visibility, args = executionDefinition(owner, args)
	}
	err = tx.QueryRowContext(ctx, `SELECT d.latest_version`+definitionFrom+` WHERE d.id=$3 AND `+visibility+` FOR SHARE OF d`, args...).Scan(&current)
	if err != nil {
		return Binding{}, registryPGError(err)
	}
	if o.ExpectedVersion != 0 && o.ExpectedVersion != current {
		return Binding{}, api.ErrConflict
	}
	conflict := `DO UPDATE SET custom_persona_override=EXCLUDED.custom_persona_override,enabled=TRUE,
        updated_at=CASE WHEN (b.custom_persona_override,b.enabled) IS DISTINCT FROM (EXCLUDED.custom_persona_override,TRUE) THEN now() ELSE b.updated_at END`
	if onlyNew {
		conflict = "DO NOTHING"
	}
	var raw []byte
	err = tx.QueryRowContext(ctx, `INSERT INTO user_agent_bindings AS b (user_id,agent_id,custom_persona_override)
        SELECT id,$3,$4 FROM users WHERE tenant_id=$1 AND subject=$2 ON CONFLICT(user_id,agent_id) `+conflict+` RETURNING to_jsonb(b)`,
		registryTenant(owner), owner.UserID, id, o.CustomPersonaOverride).Scan(&raw)
	if onlyNew && errors.Is(err, sql.ErrNoRows) {
		snap, lookupErr := querySnapshot(ctx, tx, owner, id, 0, true)
		if lookupErr != nil {
			return Binding{}, lookupErr
		}
		return snap.Binding, registryPGError(tx.Commit())
	}
	if err != nil {
		return Binding{}, registryPGError(err)
	}
	if err = tx.Commit(); err != nil {
		return Binding{}, registryPGError(err)
	}
	var b Binding
	err = json.Unmarshal(raw, &b)
	return b, err
}

// Seed serializes deployment releases by definition ID and commits the catalog as one transaction.
func (p *Postgres) Seed(ctx context.Context, seeds []Seed) error {
	seeds, err := prepareSeeds(seeds)
	if err != nil {
		return err
	}
	slices.SortFunc(seeds, func(a, b Seed) int { return strings.Compare(a.Definition.ID, b.Definition.ID) })
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var releases []Seed
	for _, s := range seeds {
		d := s.Definition
		res, err := tx.ExecContext(ctx, `INSERT INTO agent_definitions(id,visibility,archetype,latest_version,status) VALUES($1,$4,$2,$3,'ACTIVE') ON CONFLICT(id) DO NOTHING`, d.ID, d.Archetype, d.LatestVersion, d.Visibility)
		if err != nil {
			return registryPGError(err)
		}
		inserted, err := res.RowsAffected()
		if err != nil {
			return err
		}
		previous := 0
		if inserted == 0 {
			// Use a fresh READ COMMITTED statement for the version after waiting on the
			// definition lock. A join started before the wait could observe an old policy.
			err = tx.QueryRowContext(ctx, `SELECT latest_version FROM agent_definitions WHERE id=$1 AND owner_user_id IS NULL AND visibility=$3 AND archetype=$2 AND status='ACTIVE' FOR UPDATE`, d.ID, d.Archetype, d.Visibility).Scan(&previous)
			if errors.Is(err, sql.ErrNoRows) {
				return api.ErrConflict
			}
			if err != nil {
				return registryPGError(err)
			}
			if d.Visibility == PublicPlatform && previous != d.LatestVersion {
				seen, err := checkPastRelease(ctx, tx, s)
				if err != nil {
					return err
				}
				if seen {
					continue
				}
			}
			if previous > d.LatestVersion {
				continue
			}
			if previous == d.LatestVersion {
				var raw []byte
				err = tx.QueryRowContext(ctx, `SELECT to_jsonb(v) FROM agent_versions v WHERE agent_id=$1 AND version=$2`, d.ID, previous).Scan(&raw)
				if errors.Is(err, sql.ErrNoRows) {
					return api.ErrConflict
				}
				if err != nil {
					return registryPGError(err)
				}
				var current Version
				if err = json.Unmarshal(raw, &current); err != nil {
					return err
				}
				if _, err = seedAdvances(s.Version, current); err != nil {
					return err
				}
				continue
			}
		}
		if _, err = writePGVersion(ctx, tx, d.ID, previous, d.LatestVersion, s.Version); err != nil {
			return err
		}
		if previous > 0 {
			if _, err = tx.ExecContext(ctx, `UPDATE agent_definitions SET latest_version=$2,updated_at=clock_timestamp() WHERE id=$1`, d.ID, d.LatestVersion); err != nil {
				return registryPGError(err)
			}
		}
		releases = append(releases, s)
	}
	if err := checkSeedHandoffs(ctx, tx, releases); err != nil {
		return err
	}
	return registryPGError(tx.Commit())
}
