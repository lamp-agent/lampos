package storage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/api/specialists"
)

// SpecialistGate belongs to the trusted offline host. It rechecks the frozen
// suite digest and promotion thresholds at score, selection and publication.
type SpecialistGate interface {
	Authorized(api.Scope) bool
	Validate(wire.Campaign, int, wire.Scorecard) (specialists.Badge, error)
}

func NewSpecialistPostgres(db *sql.DB, gate SpecialistGate) *Postgres {
	s := NewPostgres(db)
	s.gate = gate
	return s
}

func specialistPolicy() wire.Policy {
	policy, _ := (wire.Policy{Enabled: true, Mode: wire.SuggestOnly, AllowedTargets: []string{wire.Prompt},
		CandidateCount: 2, MaxPromptGrowthPct: 15, MinTargetedGain: .01, MaxTokenGrowthPct: 20, MaxLatencyGrowthPct: 30}).Normalized()
	return policy
}

// The initiating operator owns the campaign, never the global blueprint. This
// route does not enable tenant signal harvesting, enrollment or policy editing.
func (s *Postgres) controlled(ctx context.Context, q queryer, o api.Scope, id string, lock bool) (definition, error) {
	if !api.IsSystemAgentID(id) {
		return owned(ctx, q, o, id, lock)
	}
	var d definition
	if s.gate == nil || !s.gate.Authorized(o) || specialists.Track(id) == "" {
		return d, api.ErrForbidden
	}
	h := sha256.Sum256([]byte(o.TenantID))
	query := `SELECT u.id,a.latest_version FROM agent_definitions a CROSS JOIN users u WHERE a.id=$1 AND a.status='ACTIVE' AND a.visibility='PUBLIC_PLATFORM' AND a.owner_user_id IS NULL AND u.tenant_id=$2 AND u.subject=$3`
	if lock {
		query += " FOR UPDATE OF a"
	}
	err := q.QueryRowContext(ctx, query, id, h[:], o.UserID).Scan(&d.user, &d.active)
	if errors.Is(err, sql.ErrNoRows) {
		return d, wire.ErrNotFound
	}
	d.policy = specialistPolicy()
	return d, err
}

func (s *Postgres) enqueueSpecialist(ctx context.Context, tx *sql.Tx, d definition, o api.Scope, agent, op string) (wire.Campaign, error) {
	policy, err := json.Marshal(d.policy)
	if err != nil {
		return wire.Campaign{}, err
	}
	var id string
	// Definition is locked. Retry lookup takes precedence over the open-campaign
	// check so a delayed retry also returns its original terminal result.
	err = tx.QueryRowContext(ctx, `SELECT id FROM evolution_campaigns WHERE user_id=$1 AND agent_id=$2 AND operation_id=$3`, d.user, agent, op).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		// An operator may lose authority while a release is pending. Retire their
		// unreviewed campaign under the same lock so a new administrator can safely
		// start over without acquiring the former administrator's credentials.
		var previous string
		var initiator api.Scope
		err = tx.QueryRowContext(ctx, `SELECT c.id,c.tenant_subject,u.subject FROM evolution_campaigns c JOIN users u ON u.id=c.user_id WHERE c.agent_id=$1 AND c.status IN ('QUEUED','RUNNING','PENDING_APPROVAL') FOR UPDATE OF c`, agent).Scan(&previous, &initiator.TenantID, &initiator.UserID)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return wire.Campaign{}, err
		}
		if err == nil {
			if s.gate.Authorized(initiator) {
				return wire.Campaign{}, api.ErrConflict
			}
			if err = retireRevokedSpecialist(ctx, tx, previous); err != nil {
				return wire.Campaign{}, err
			}
		}
		err = tx.QueryRowContext(ctx, `INSERT INTO evolution_campaigns(user_id,tenant_subject,agent_id,baseline_version,operation_id,status,policy)
   VALUES($1,$2,$3,$4,$5,'QUEUED',$6) ON CONFLICT DO NOTHING RETURNING id`, d.user, o.TenantID, agent, d.active, op, string(policy)).Scan(&id)
		if errors.Is(err, sql.ErrNoRows) {
			return wire.Campaign{}, api.ErrConflict
		}
	}
	if err != nil {
		return wire.Campaign{}, err
	}
	c, err := get(ctx, tx, d.user, agent, id, false, false)
	if err != nil {
		return c, err
	}
	return c, tx.Commit()
}

// Caller holds the campaign row lock from admission or claim.
func retireRevokedSpecialist(ctx context.Context, tx *sql.Tx, id string) error {
	if _, err := tx.ExecContext(ctx, `UPDATE agent_versions v SET lifecycle_state='REJECTED_BY_GATE' FROM evolution_candidates c WHERE c.campaign_id=$1 AND c.agent_id=v.agent_id AND c.candidate_version=v.version AND v.lifecycle_state='CANDIDATE'`, id); err != nil {
		return err
	}
	return checked(tx.ExecContext(ctx, `UPDATE evolution_campaigns SET status='FAILED',reason='operator_revoked',epoch=epoch+1,worker=NULL,lease_expires_at=NULL,updated_at=clock_timestamp() WHERE id=$1 AND status IN ('QUEUED','RUNNING','PENDING_APPROVAL')`, id))
}
func (s *Postgres) validateSpecialist(c wire.Campaign, version int, card wire.Scorecard) (specialists.Badge, error) {
	if s.gate == nil || card.Verdict != wire.Passed || !permittedScore(specialistPolicy(), card) {
		return specialists.Badge{}, api.ErrForbidden
	}
	badge, err := s.gate.Validate(c, version, card)
	if err != nil || !badge.MeetsBaseline || badge.Version != version || badge.Track != specialists.Track(c.AgentID) || badge.Source != "candidate" || badge.Cases < 4 || badge.Passed < 1 || badge.Passed > badge.Cases {
		return specialists.Badge{}, api.ErrForbidden
	}
	return badge, nil
}

// System releases have no tenant canary cohort. An explicit operator decision
// and a full slice gate replace traffic sampling for these global revisions.
func (s *Postgres) decideSpecialist(ctx context.Context, tx *sql.Tx, d definition, c wire.Campaign, action string) (wire.Campaign, error) {
	if action == "approve" && c.Status == wire.Promoted || action == "reject" && c.Status == wire.Rejected || action == "rollback" && c.Status == wire.RolledBack {
		return c, nil
	}
	if c.Winner <= 0 {
		return c, api.ErrConflict
	}
	from, to := c.BaselineVersion, c.Winner
	next := wire.Promoted
	if action == "rollback" {
		if c.Status != wire.Promoted || d.active != c.Winner {
			return c, api.ErrConflict
		}
		from, to = c.Winner, c.BaselineVersion
		next = wire.RolledBack
		if err := setVersion(ctx, tx, c.AgentID, from, "ACTIVE", "ARCHIVED", true); err != nil {
			return c, err
		}
		if err := checked(tx.ExecContext(ctx, `UPDATE agent_versions SET lifecycle_state='ACTIVE' WHERE agent_id=$1 AND version=$2 AND lifecycle_state='ARCHIVED' AND NOT rolled_back`, c.AgentID, to)); err != nil {
			return c, err
		}
	} else {
		if c.Status != wire.PendingApproval || !d.current(c) {
			return c, api.ErrConflict
		}
		switch action {
		case "reject":
			if err := setVersion(ctx, tx, c.AgentID, to, "CANDIDATE", "ARCHIVED", true); err != nil {
				return c, err
			}
			next = wire.Rejected
		case "approve":
			var score *wire.Scorecard
			for _, candidate := range c.Candidates {
				if candidate.Version == c.Winner {
					score = candidate.Score
				}
			}
			if score == nil {
				return c, api.ErrConflict
			}
			badge, err := s.validateSpecialist(c, c.Winner, *score)
			if err != nil {
				return c, err
			}
			raw, err := json.Marshal(badge)
			if err != nil {
				return c, api.ErrInvalid
			}
			if err = setVersion(ctx, tx, c.AgentID, from, "ACTIVE", "ARCHIVED", false); err != nil {
				return c, err
			}
			if err = checked(tx.ExecContext(ctx, `UPDATE agent_versions SET lifecycle_state='ACTIVE',specialist_badge=$4 WHERE agent_id=$1 AND version=$2 AND lifecycle_state='CANDIDATE' AND parent_version=$3 AND NOT rolled_back`, c.AgentID, to, from, string(raw))); err != nil {
				return c, err
			}
		default:
			return c, api.ErrInvalid
		}
	}
	// Mark the campaign terminal before moving the pointer. The manual-publish
	// trigger must only supersede other campaigns tied to the displaced head.
	if err := checked(tx.ExecContext(ctx, `UPDATE evolution_campaigns SET status=$2,updated_at=clock_timestamp() WHERE id=$1 AND status=$3`, c.ID, next, c.Status)); err != nil {
		return c, err
	}
	if next != wire.Rejected {
		if err := checked(tx.ExecContext(ctx, `UPDATE agent_definitions SET latest_version=$2,updated_at=clock_timestamp() WHERE id=$1 AND latest_version=$3 AND visibility='PUBLIC_PLATFORM' AND owner_user_id IS NULL`, c.AgentID, to, from)); err != nil {
			return c, err
		}
	}
	result, err := get(ctx, tx, d.user, c.AgentID, c.ID, false, false)
	if err != nil {
		return c, err
	}
	return result, tx.Commit()
}
