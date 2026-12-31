// Package pgstore persists canonical session events and durable runs in PostgreSQL.
package pgstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

// Postgres stores canonical events on one writable PostgreSQL server.
type Postgres struct {
	db        *sql.DB
	notifyRun func(contracts.RunWatermark)
}

func NewPostgres(db *sql.DB) *Postgres { return &Postgres{db: db} }

// NewPostgresWithRunNotifier delivers best-effort wakeups after worker
// commits. The callback must be nonblocking and safe for concurrent use.
func NewPostgresWithRunNotifier(db *sql.DB, notify func(contracts.RunWatermark)) *Postgres {
	return &Postgres{db: db, notifyRun: notify}
}

func (p *Postgres) runCommitted(ctx context.Context, r contracts.Run, seq uint64) {
	if p.notifyRun != nil && seq != 0 && contracts.WorkerCompartment(ctx).Class == traffic.Live {
		p.notifyRun(contracts.RunWatermark{SessionID: r.SessionID, RunID: r.ID, Seq: seq})
	}
}

var _ contracts.Repository = (*Postgres)(nil)

func pgError(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return contracts.ErrNotFound
	}
	var pg interface{ SQLState() string }
	if errors.As(err, &pg) {
		switch pg.SQLState() {
		case "23505", "40001", "40P01":
			return fmt.Errorf("%w: PostgreSQL write conflict (%s)", api.ErrConflict, pg.SQLState())
		case "23503":
			return contracts.ErrNotFound
		case "23514", "23502", "22001", "22003", "22021", "22P02", "22P05":
			return fmt.Errorf("%w: PostgreSQL invariant (%s)", api.ErrInvalid, pg.SQLState())
		}
	}
	return err
}

const pgOwnedDot = "SELECT d.id FROM dots d JOIN users u ON u.id=d.user_id WHERE u.tenant_id=$1 AND u.subject=$2 AND NOT u.erasing"

// Resolve the stable behavior pin only while that revision remains eligible.
const effectiveSessionPin = `CASE WHEN s.app_id IS NULL THEN s.evolution_version
 ELSE lamp_business_pin(s.id,s.agent_id,s.app_id,s.evolution_version,false) END`
const sessionPinJoin = ` LEFT JOIN agent_versions pin ON pin.agent_id=s.agent_id AND pin.version=` + effectiveSessionPin + sessionPinEligible
const admissionPinJoin = ` LEFT JOIN agent_versions pin ON pin.agent_id=s.agent_id AND pin.version=lamp_business_pin(s.id,s.agent_id,s.app_id,s.evolution_version,true)` + sessionPinEligible
const sessionPinEligible = `
 AND NOT pin.rolled_back AND pin.lifecycle_state IN ('ACTIVE','CANARY','ARCHIVED')
 AND CASE WHEN s.app_id IS NOT NULL THEN lamp_business_session_authorized(s.id)
 ELSE EXISTS(SELECT 1 FROM agent_definitions definition JOIN users creator ON creator.id=definition.owner_user_id
 JOIN dots room ON room.id=s.dot_id JOIN users participant ON participant.id=room.user_id AND participant.tenant_id=creator.tenant_id
 WHERE definition.id=s.agent_id) END `

// A revoked immutable pin must never silently fall through to the active release.
const sessionAgentJoin = ` JOIN agent_versions v ON v.agent_id=s.agent_id AND
 ((s.specialist_version=0 AND v.lifecycle_state='ACTIVE') OR
 (s.specialist_version>0 AND v.version=s.specialist_version AND v.lifecycle_state IN ('ACTIVE','ARCHIVED') AND NOT v.rolled_back
 AND EXISTS(SELECT 1 FROM platform_agent_releases released WHERE released.agent_id=v.agent_id AND released.version=v.version)))`

const pgSessionVersionJoin = sessionAgentJoin + sessionPinJoin

const pgSessionBehavior = "COALESCE(pin.version,v.version)"

const pgOwnedSessions = `SELECT id,dot_id,kind,title,COALESCE(parent_session_id::text,''),
	COALESCE(spawned_from_event_id::text,''),COALESCE(latest_summary_event_id::text,''),last_seq_no,s.agent_id,` + pgSessionBehavior + `,s.specialist_version,COALESCE(delegation_ceiling::text,''),COALESCE(app_id,''),COALESCE(external_session_key,''),topology,
	COALESCE(forked_from_session_id::text,''),fork_point_seq_no,active_head_seq_no,lineage_revision,COALESCE(fork_profile_kind,'')
	FROM sessions s` + pgSessionVersionJoin + `WHERE dot_id=(` + pgOwnedDot + `)`

const pgSessions = pgOwnedSessions + " AND status='ACTIVE'"

func pgSession(ctx context.Context, q reader, owner api.Scope, id, lock string) (harness.Session, error) {
	if err := owner.Validate(); err != nil {
		return harness.Session{}, err
	}
	if !contracts.ValidID(id) {
		return harness.Session{}, contracts.ErrNotFound
	}
	if lock != "" {
		lock += " OF s"
	}
	s, err := scanSession(q.QueryRowContext(ctx, pgSessions+" AND id=$3"+lock, contracts.TenantDigest(owner.TenantID), owner.UserID, id), owner)
	return s, pgError(err)
}

func (p *Postgres) Get(ctx context.Context, o api.Scope, id string) (harness.Session, error) {
	return pgSession(ctx, p.db, o, id, "")
}

// windowHead validates the same active session, published Agent and owner as
// Get. The projection depends only on the physical sequence and lineage. The
// full behavior pin and delegation policy are resolved separately at dispatch.
func (p *Postgres) windowHead(ctx context.Context, o api.Scope, id string) (uint64, uint64, error) {
	if err := o.Validate(); err != nil {
		return 0, 0, err
	}
	if !contracts.ValidID(id) {
		return 0, 0, contracts.ErrNotFound
	}
	const query = `SELECT s.last_seq_no, s.lineage_revision FROM sessions s` + sessionAgentJoin +
		` WHERE s.id=$3 AND s.status='ACTIVE' AND s.dot_id=(` + pgOwnedDot + `)`
	var head, revision uint64
	err := p.db.QueryRowContext(ctx, query, contracts.TenantDigest(o.TenantID), o.UserID, id).Scan(&head, &revision)
	return head, revision, pgError(err)
}

func (p *Postgres) GetArchivedTask(ctx context.Context, owner api.Scope, id string) (harness.Session, error) {
	if err := owner.Validate(); err != nil {
		return harness.Session{}, err
	}
	if !contracts.ValidID(id) {
		return harness.Session{}, contracts.ErrNotFound
	}
	s, err := scanSession(p.db.QueryRowContext(ctx, pgOwnedSessions+" AND id=$3 AND status='ARCHIVED' AND kind='TASK_SUBSESSION'", contracts.TenantDigest(owner.TenantID), owner.UserID, id), owner)
	return s, pgError(err)
}

func (p *Postgres) EnsureDot(ctx context.Context, o api.Scope) (harness.Dot, harness.Session, error) {
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return harness.Dot{}, harness.Session{}, err
	}
	defer tx.Rollback()
	dot, s, err := EnsurePostgresDotTx(ctx, tx, o)
	if err != nil {
		return dot, s, err
	}
	return dot, s, pgError(tx.Commit())
}

// EnsurePostgresDotTx provisions or retrieves one user's Dot and primary session
// inside the caller's READ COMMITTED transaction. The caller owns the commit.
func EnsurePostgresDotTx(ctx context.Context, tx *sql.Tx, o api.Scope) (harness.Dot, harness.Session, error) {
	return EnsurePostgresDotInRegionTx(ctx, tx, o, "")
}

// EnsurePostgresDotInRegionTx binds the initial region to trusted deployment
// configuration. Login and app provisioning may never move an existing owner.
func EnsurePostgresDotInRegionTx(ctx context.Context, tx *sql.Tx, o api.Scope, region string) (harness.Dot, harness.Session, error) {
	var dot harness.Dot
	var s harness.Session
	if err := o.Validate(); err != nil {
		return dot, s, err
	}
	if _, err := traffic.ForRequest(ctx, o.TenantID, o.UserID); err != nil {
		return dot, s, err
	}
	if utf8.RuneCountInString(o.UserID) > 255 || strings.IndexByte(o.UserID, 0) >= 0 {
		return dot, s, fmt.Errorf("%w: invalid user subject", api.ErrInvalid)
	}
	var user string
	// Concurrent identity inserts serialize on the unique index. A separate
	// statement under READ COMMITTED sees the winner and locks the owner row.
	digest := contracts.TenantDigest(o.TenantID)
	if appID, ok := strings.CutPrefix(o.TenantID, "app."); ok {
		var cell string
		err := tx.QueryRowContext(ctx, "SELECT data_region FROM tenant_apps WHERE id=$1 FOR SHARE", appID).Scan(&cell)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return dot, s, pgError(err)
		}
		if err == nil {
			if region != "" && region != cell {
				return dot, s, api.ErrConflict
			}
			region = cell
		}
	}
	if region != "" && !api.ValidDataRegion(region) {
		return dot, s, api.ErrInvalid
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO users(tenant_id,subject,tenant_subject,data_region) VALUES($1,$2,$3,COALESCE(NULLIF($4,''),'default'))
		ON CONFLICT(tenant_id,subject) DO UPDATE SET tenant_subject=EXCLUDED.tenant_subject
		WHERE users.tenant_subject IS NULL`, digest, o.UserID, []byte(o.TenantID), region)
	if err != nil {
		return dot, s, pgError(err)
	}
	var existing string
	if err = tx.QueryRowContext(ctx, "SELECT id,data_region FROM users WHERE tenant_id=$1 AND subject=$2 AND NOT erasing FOR UPDATE", digest, o.UserID).Scan(&user, &existing); err != nil {
		return dot, s, pgError(err)
	}
	if region != "" && existing != region {
		return dot, s, api.ErrConflict
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO dots(user_id) VALUES($1) ON CONFLICT(user_id) DO NOTHING", user)
	if err != nil {
		return dot, s, pgError(err)
	}
	dot.Owner = o
	if err = tx.QueryRowContext(ctx, "SELECT id FROM dots WHERE user_id=$1", user).Scan(&dot.ID); err != nil {
		return dot, s, pgError(err)
	}
	// The default binding and its primary are part of user provisioning,
	// including gateway authentication flows using the caller's transaction.
	_, err = tx.ExecContext(ctx, `INSERT INTO user_agent_bindings (user_id,agent_id) VALUES ($1,'dot-default') ON CONFLICT (user_id,agent_id) DO NOTHING`, user)
	if err != nil {
		return dot, s, pgError(err)
	}
	s, err = pgOpenAgentSession(ctx, tx, dot, user, harness.DefaultAgentID, "", "")
	if err != nil {
		return dot, s, err
	}
	return dot, s, nil
}

func (p *Postgres) CreateTask(ctx context.Context, s harness.Session) error {
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := pgCreateTask(ctx, tx, s); err != nil {
		return err
	}
	return pgError(tx.Commit())
}

func pgCreateTask(ctx context.Context, tx *sql.Tx, s harness.Session) error {
	if s.ExternalSessionKey != "" {
		return api.ErrInvalid
	}
	if err := s.Validate(); err != nil {
		return err
	}
	if err := contracts.ValidateTitle(s.Title, true); err != nil {
		return err
	}
	if s.Kind != harness.Task || s.LastSeq != 0 || s.LatestSummaryEventID != "" || s.ForkedFromSessionID != "" || s.ForkProfileKind != "" || s.ForkPointSeqNo != 0 || s.ActiveHeadSeqNo != nil || s.LineageRevision != 0 ||
		!contracts.ValidID(s.ID) || !contracts.ValidID(s.DotID) || (s.ParentSessionID != "" && (!contracts.ValidID(s.ParentSessionID) || !contracts.ValidID(s.SpawnedFromEventID))) {
		return api.ErrInvalid
	}
	if err := pgCheckTaskAgent(ctx, tx, s); err != nil {
		return err
	}
	if err := reserveSessionID(ctx, tx, s.DotID, s.ID); err != nil {
		return err
	}
	var id string
	err := tx.QueryRowContext(ctx, `INSERT INTO sessions (id,dot_id,kind,title,parent_session_id,spawned_from_event_id,agent_id,delegation_ceiling,app_id,specialist_version)
		SELECT $3,d.id,'TASK_SUBSESSION',$5,$6,$7,$8,NULLIF($9,'')::jsonb,$10,$11 FROM dots d WHERE d.id=(`+pgOwnedDot+`) AND d.id=$4
		RETURNING id`, contracts.TenantDigest(s.Owner.TenantID), s.Owner.UserID, s.ID, s.DotID, s.Title, nilID(s.ParentSessionID), nilID(s.SpawnedFromEventID), s.AgentID, s.DelegationCeiling, nilID(s.AppID), s.SpecialistVersion).Scan(&id)
	if err != nil {
		return pgError(err)
	}
	// The inserting trigger assigns the route while the definition is locked.
	created, err := pgSession(ctx, tx, s.Owner, id, "")
	if err == nil && created.AgentVersion != s.AgentVersion {
		return api.ErrConflict
	}
	return err
}

func (p *Postgres) ArchiveTask(ctx context.Context, o api.Scope, id string) error {
	return p.updateTask(ctx, o, id, true, "UPDATE sessions SET status='ARCHIVED' WHERE id=$1", id)
}

func (p *Postgres) RenameTask(ctx context.Context, o api.Scope, id, title string) error {
	if err := contracts.ValidateTitle(title, false); err != nil {
		return err
	}
	return p.updateTask(ctx, o, id, false, "UPDATE sessions SET title=$2 WHERE id=$1", id, title)
}

func (p *Postgres) updateTask(ctx context.Context, o api.Scope, id string, archive bool, query string, args ...any) error {
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	s, err := pgSession(ctx, tx, o, id, " FOR UPDATE")
	if archive && contracts.ValidID(id) && errors.Is(err, contracts.ErrNotFound) {
		// A retry after the SQL commit must still authorize the separate workspace purge.
		var owned int
		return pgError(tx.QueryRowContext(ctx, "SELECT 1 FROM sessions WHERE dot_id=("+pgOwnedDot+") AND id=$3 AND status='ARCHIVED' AND kind='TASK_SUBSESSION'", contracts.TenantDigest(o.TenantID), o.UserID, id).Scan(&owned))
	}
	if err != nil {
		return err
	}
	if err := s.CanDelete(); err != nil {
		return err
	}
	if archive { // Archive closes admission for new runs while the session row is locked.
		var active bool
		if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM agent_runs WHERE session_id=$1 AND status NOT IN ('COMPLETED','COMPLETED_SUPPRESSED','FAILED','CANCELED','QUARANTINED_POISON_PILL'))", id).Scan(&active); err != nil {
			return pgError(err)
		}
		if active {
			return api.ErrConflict
		}
	}
	if _, err := tx.ExecContext(ctx, query, args...); err != nil {
		return pgError(err)
	}
	return pgError(tx.Commit())
}

func (p *Postgres) ListTasks(ctx context.Context, o api.Scope, afterID string, limit int) ([]harness.Session, error) {
	if err := contracts.ValidateTaskPage(o, afterID, limit); err != nil {
		return nil, err
	}
	rows, err := p.db.QueryContext(ctx, pgSessions+` AND kind='TASK_SUBSESSION' AND ($3::uuid IS NULL OR id>$3)
		ORDER BY id LIMIT $4`, contracts.TenantDigest(o.TenantID), o.UserID, nilID(afterID), limit)
	if err != nil {
		return nil, pgError(err)
	}
	defer rows.Close()
	out := make([]harness.Session, 0, limit)
	for rows.Next() {
		s, err := scanSession(rows, o)
		if err != nil {
			return nil, pgError(err)
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

type scanner interface {
	Scan(...any) error
}

type reader interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func scanSession(row scanner, owner api.Scope) (harness.Session, error) {
	s := harness.Session{Owner: owner}
	err := row.Scan(&s.ID, &s.DotID, &s.Kind, &s.Title, &s.ParentSessionID, &s.SpawnedFromEventID, &s.LatestSummaryEventID, &s.LastSeq, &s.AgentID, &s.AgentVersion, &s.SpecialistVersion, &s.DelegationCeiling, &s.AppID, &s.ExternalSessionKey, &s.Topology, &s.ForkedFromSessionID, &s.ForkPointSeqNo, &s.ActiveHeadSeqNo, &s.LineageRevision, &s.ForkProfileKind)
	if err != nil {
		return harness.Session{}, pgError(err)
	}
	return s, s.Validate()
}

func nilID(id string) any {
	if id == "" {
		return nil
	}
	return id
}
