// Package storage owns PostgreSQL campaign leases, immutable proposals and rollout transitions.
package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	_ "github.com/lib/pq"
)

type Postgres struct {
	db   *sql.DB
	gate SpecialistGate
}

func NewPostgres(db *sql.DB) *Postgres { return &Postgres{db: db} }

var _ wire.Store = (*Postgres)(nil)

type queryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}
type scanner interface{ Scan(...any) error }
type definition struct {
	user   string
	active int
	policy wire.Policy
}

func owned(ctx context.Context, q queryer, o api.Scope, id string, lock bool) (definition, error) {
	var d definition
	if err := o.Validate(); err != nil {
		return d, err
	}
	if !api.ValidAgentID(id) {
		return d, api.ErrInvalid
	}
	hash := sha256.Sum256([]byte(o.TenantID))
	query := `SELECT u.id,a.latest_version,a.evolution_policy FROM agent_definitions a JOIN users u ON u.id=a.owner_user_id WHERE a.id=$1 AND a.status='ACTIVE' AND a.visibility IN ('PRIVATE','PUBLIC') AND u.tenant_id=$2 AND u.subject=$3`
	if lock {
		query += " FOR UPDATE OF a"
	}
	var raw []byte
	err := q.QueryRowContext(ctx, query, id, hash[:], o.UserID).Scan(&d.user, &d.active, &raw)
	if errors.Is(err, sql.ErrNoRows) {
		return d, wire.ErrNotFound
	}
	if err != nil {
		return d, err
	}
	if err = json.Unmarshal(raw, &d.policy); err != nil {
		return d, err
	}
	d.policy, err = d.policy.Normalized()
	return d, err
}
func (s *Postgres) GetPolicy(ctx context.Context, o api.Scope, id string) (wire.Policy, error) {
	d, err := s.controlled(ctx, s.db, o, id, false)
	return d.policy, err
}
func (s *Postgres) ConfigurePolicy(ctx context.Context, o api.Scope, id string, p wire.Policy) (wire.Policy, error) {
	p, err := p.Normalized()
	if err != nil {
		return p, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return p, err
	}
	defer tx.Rollback()
	d, err := owned(ctx, tx, o, id, true)
	if err != nil {
		return p, err
	}
	raw, _ := json.Marshal(p)
	old, _ := json.Marshal(d.policy)
	if !bytes.Equal(old, raw) {
		if err = stopCampaigns(ctx, tx, id, "evolution policy changed"); err != nil {
			return p, err
		}
		if _, err = tx.ExecContext(ctx, "UPDATE agent_definitions SET evolution_policy=$2,updated_at=clock_timestamp() WHERE id=$1", id, string(raw)); err != nil {
			return p, err
		}
	}
	return p, tx.Commit()
}

const campaignCols = `id,agent_id,baseline_version,COALESCE(winner,0),status,policy,harvested_case_ids,diagnosis_summary,reason,created_at,updated_at`

func scanCampaign(row scanner) (wire.Campaign, error) {
	var c wire.Campaign
	var p, ids []byte
	err := row.Scan(&c.ID, &c.AgentID, &c.BaselineVersion, &c.Winner, &c.Status, &p, &ids, &c.Diagnosis, &c.Reason, &c.CreatedAt, &c.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return c, wire.ErrNotFound
	}
	if err != nil {
		return c, err
	}
	if err = json.Unmarshal(p, &c.Policy); err != nil {
		return c, err
	}
	err = json.Unmarshal(ids, &c.CaseIDs)
	return c, err
}

const blueprintExpr = `(to_jsonb(v)-'specialist_badge'-'parent_version'-'lifecycle_state'-'rolled_back')`

func candidates(ctx context.Context, q queryer, id string, private bool) ([]wire.Candidate, error) {
	projection := "NULL::jsonb"
	if private {
		projection = blueprintExpr
	}
	rows, err := q.QueryContext(ctx, `SELECT c.ordinal,coalesce(c.candidate_version,0), c.mutation_diff,c.synthesized_skill_digests,c.scorecard,`+projection+` FROM evolution_candidates c LEFT JOIN agent_versions v ON v.agent_id=c.agent_id AND v.version=c.candidate_version WHERE c.campaign_id=$1 ORDER BY c.ordinal`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []wire.Candidate
	for rows.Next() {
		var c wire.Candidate
		var digests, score, diff, bp []byte
		if err := rows.Scan(&c.Ordinal, &c.Version, &diff, &digests, &score, &bp); err != nil {
			return nil, err
		}
		c.MutationDiff = diff
		c.Blueprint = bp
		if err := json.Unmarshal(digests, &c.SkillDigests); err != nil {
			return nil, err
		}
		if len(score) > 0 {
			if err := json.Unmarshal(score, &c.Score); err != nil {
				return nil, err
			}
		}
		out = append(out, c)
	}
	return out, rows.Err()
}
func get(ctx context.Context, q queryer, user, agent, id string, lock, private bool) (wire.Campaign, error) {
	query := "SELECT " + campaignCols + " FROM evolution_campaigns WHERE id=$1 AND agent_id=$2 AND user_id=$3"
	if lock {
		query += " FOR UPDATE"
	}
	c, err := scanCampaign(q.QueryRowContext(ctx, query, id, agent, user))
	if err != nil {
		return c, err
	}
	c.Candidates, err = candidates(ctx, q, id, private)
	return c, err
}
func (s *Postgres) List(ctx context.Context, o api.Scope, agent string) ([]wire.Campaign, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	d, err := s.controlled(ctx, tx, o, agent, false)
	if err != nil {
		return nil, err
	}
	scope := "user_id=$1"
	if api.IsSystemAgentID(agent) {
		scope = "(user_id=$1 OR status IN ('PROMOTED','ROLLED_BACK'))"
	}
	rows, err := tx.QueryContext(ctx, "SELECT "+campaignCols+" FROM evolution_campaigns WHERE "+scope+" AND agent_id=$2 ORDER BY created_at DESC,id LIMIT 100", d.user, agent)
	if err != nil {
		return nil, err
	}
	items := []wire.Campaign{}
	for rows.Next() {
		c, err := scanCampaign(rows)
		if err != nil {
			rows.Close()
			return nil, err
		}
		items = append(items, c)
	}
	if err = errors.Join(rows.Err(), rows.Close()); err != nil {
		return nil, err
	}
	for i := range items {
		items[i].Candidates, err = candidates(ctx, tx, items[i].ID, false)
		if err != nil {
			return nil, err
		}
	}
	return items, tx.Commit()
}
func (s *Postgres) Trigger(ctx context.Context, o api.Scope, agent, op string) (wire.Campaign, error) {
	var c wire.Campaign
	if strings.TrimSpace(op) == "" || len(op) > 200 {
		return c, api.ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return c, err
	}
	defer tx.Rollback()
	d, err := s.controlled(ctx, tx, o, agent, true)
	if err != nil {
		return c, err
	}
	if api.IsSystemAgentID(agent) {
		return s.enqueueSpecialist(ctx, tx, d, o, agent, op)
	}
	var id sql.NullString
	if err = tx.QueryRowContext(ctx, "SELECT lamp_enqueue_evolution_cycle($1,$2,$3,$4,false)", agent, d.user, o.TenantID, op).Scan(&id); err != nil {
		return c, err
	}
	if !id.Valid {
		return c, api.ErrConflict
	}
	c, err = get(ctx, tx, d.user, agent, id.String, false, false)
	if err != nil {
		return c, err
	}
	return c, tx.Commit()
}
func validTTL(d time.Duration) bool { return d >= time.Millisecond && d <= 24*time.Hour }
func (s *Postgres) Claim(ctx context.Context, worker string, ttl time.Duration) (*wire.Lease, error) {
	if strings.TrimSpace(worker) == "" || len(worker) > 160 || !validTTL(ttl) {
		return nil, api.ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var id, agent, user string
	l := wire.Lease{Worker: worker}
	var cases []byte
	err = tx.QueryRowContext(ctx, `WITH pick AS (SELECT id FROM evolution_campaigns WHERE status='QUEUED' OR (status='RUNNING' AND lease_expires_at<=clock_timestamp()) ORDER BY created_at,id LIMIT 1 FOR UPDATE SKIP LOCKED)
 UPDATE evolution_campaigns c SET status='RUNNING',epoch=epoch+1,worker=$1,lease_expires_at=clock_timestamp()+$2*interval '1 millisecond',updated_at=clock_timestamp()
 FROM pick,users u WHERE c.id=pick.id AND u.id=c.user_id RETURNING c.id,c.agent_id,c.user_id,c.epoch,c.tenant_subject,u.subject,c.harvested_cases`, worker, ttl.Milliseconds()).Scan(&id, &agent, &user, &l.Epoch, &l.Owner.TenantID, &l.Owner.UserID, &cases)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	l.Campaign, err = get(ctx, tx, user, agent, id, false, true)
	if err != nil {
		return nil, err
	}
	if err = json.Unmarshal(cases, &l.Cases); err != nil {
		return nil, err
	}
	var base []byte
	if err = tx.QueryRowContext(ctx, `SELECT `+blueprintExpr+` FROM agent_versions v WHERE v.agent_id=$1 AND v.version=$2`, agent, l.Campaign.BaselineVersion).Scan(&base); err != nil {
		return nil, err
	}
	l.Baseline = base
	if api.IsSystemAgentID(agent) {
		if s.gate == nil || !s.gate.Authorized(l.Owner) || !api.ValidAgentID(agent) {
			if err = retireRevokedSpecialist(ctx, tx, id); err != nil {
				return nil, err
			}
			return nil, tx.Commit()
		}
		// The embedded track is the sole source of specialist evidence.
		return &l, tx.Commit()
	}
	rows, err := tx.QueryContext(ctx, `SELECT f.id,f.session_id,coalesce(f.run_id::text,''),f.kind,f.event_seq,f.created_at
 FROM friction_signals f JOIN sessions s ON s.id=f.session_id JOIN dots d ON d.id=s.dot_id WHERE f.campaign_id=$1 AND f.user_id=$2 AND d.user_id=f.user_id AND s.agent_id=$3 AND f.agent_id=$3 AND f.agent_version=$4 ORDER BY f.created_at,f.id LIMIT 64`, id, user, agent, l.Campaign.BaselineVersion)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		v := wire.Signal{Owner: l.Owner, AgentID: agent, AgentVersion: l.Campaign.BaselineVersion}
		if err := rows.Scan(&v.ID, &v.SessionID, &v.RunID, &v.Kind, &v.EventSeq, &v.CreatedAt); err != nil {
			rows.Close()
			return nil, err
		}
		l.Signals = append(l.Signals, v)
	}
	if err = errors.Join(rows.Err(), rows.Close()); err != nil {
		return nil, err
	}
	rows, err = tx.QueryContext(ctx, `SELECT left(cc.scorecard->>'reason',512) FROM evolution_candidates cc JOIN evolution_campaigns c ON c.id=cc.campaign_id
 WHERE c.user_id=$1 AND c.agent_id=$2 AND c.id<>$3 AND cc.gate_verdict='REJECTED' AND length(cc.scorecard->>'reason')>0
 AND cc.scorecard->'evidence'->'holdout' IS NULL ORDER BY c.created_at DESC,cc.ordinal LIMIT 12`, user, agent, id)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var reason string
		if err := rows.Scan(&reason); err != nil {
			rows.Close()
			return nil, err
		}
		l.Rejections = append(l.Rejections, reason)
	}
	if err = errors.Join(rows.Err(), rows.Close()); err != nil {
		return nil, err
	}
	return &l, tx.Commit()
}

const fence = `id=$1 AND status='RUNNING' AND worker=$2 AND epoch=$3 AND lease_expires_at>clock_timestamp()`

func checked(result sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return fmt.Errorf("%w: campaign lease or state changed", api.ErrConflict)
	}
	return nil
}
func (s *Postgres) Renew(ctx context.Context, l wire.Lease, d time.Duration) error {
	if !validTTL(d) {
		return api.ErrInvalid
	}
	if err := l.Owner.Validate(); err != nil {
		return err
	}
	if api.IsSystemAgentID(l.Campaign.AgentID) && (s.gate == nil || !s.gate.Authorized(l.Owner)) {
		return api.ErrForbidden
	}
	hash := sha256.Sum256([]byte(l.Owner.TenantID))
	return checked(s.db.ExecContext(ctx, "UPDATE evolution_campaigns SET lease_expires_at=clock_timestamp()+$4*interval '1 millisecond' WHERE "+fence+" AND agent_id=$5 AND user_id=(SELECT id FROM users WHERE tenant_id=$6 AND subject=$7)", l.Campaign.ID, l.Worker, l.Epoch, d.Milliseconds(), l.Campaign.AgentID, hash[:], l.Owner.UserID))
}

type work struct {
	*sql.Tx
	d definition
	c wire.Campaign
}

func (s *Postgres) work(ctx context.Context, l wire.Lease) (work, error) {
	var w work
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return w, err
	}
	d, err := s.controlled(ctx, tx, l.Owner, l.Campaign.AgentID, true)
	if err != nil {
		tx.Rollback()
		return w, err
	}
	var valid bool
	err = tx.QueryRowContext(ctx, "SELECT true FROM evolution_campaigns WHERE "+fence+" AND user_id=$4 AND agent_id=$5 FOR UPDATE", l.Campaign.ID, l.Worker, l.Epoch, d.user, l.Campaign.AgentID).Scan(&valid)
	if errors.Is(err, sql.ErrNoRows) {
		err = api.ErrConflict
	}
	if err != nil {
		tx.Rollback()
		return w, err
	}
	c, err := get(ctx, tx, d.user, l.Campaign.AgentID, l.Campaign.ID, false, false)
	if err != nil {
		tx.Rollback()
		return w, err
	}
	return work{tx, d, c}, nil
}
func (w work) touch(ctx context.Context, l wire.Lease) error {
	return checked(w.ExecContext(ctx, "UPDATE evolution_campaigns SET updated_at=clock_timestamp() WHERE "+fence, l.Campaign.ID, l.Worker, l.Epoch))
}
func (w work) current() bool { return w.d.current(w.c) }
func (d definition) current(c wire.Campaign) bool {
	p, err := c.Policy.Normalized()
	if err != nil || !d.policy.Enabled || d.active != c.BaselineVersion {
		return false
	}
	a, _ := json.Marshal(d.policy)
	b, _ := json.Marshal(p)
	return bytes.Equal(a, b)
}
