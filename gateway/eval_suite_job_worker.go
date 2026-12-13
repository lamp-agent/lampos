package gateway

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

type agentEvalWorker struct {
	wake chan struct{}
	stop func()
}

func (w *agentEvalWorker) notify() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// Each Runtime takes one case at a time. Enqueue hints reduce local latency.
// The database is the source of work, including after process death.
func (s *service) startAgentEvalJobs(ctx context.Context, c *clients) {
	if s.db == nil || s.agents == nil || !s.roles.Harness || s.shadowOnly || c == nil || c.registry == nil {
		return
	}
	work, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	w := &agentEvalWorker{wake: make(chan struct{}, 1), stop: func() { cancel(); <-done }}
	s.evalJobs = w
	go func() {
		defer close(done)
		for work.Err() == nil {
			if defcon.Current() < defcon.ShedLuxury {
				claim, err := s.claimEvalCase(work)
				if err == nil && claim != nil {
					err = s.executeEvalCase(work, c, *claim)
					if err == nil {
						continue
					}
				}
				if err != nil && work.Err() == nil {
					slog.WarnContext(work, "creator evaluation deferred after storage error")
				}
			}
			select {
			case <-work.Done():
				return
			case <-w.wake:
			case <-time.After(2 * time.Second):
			}
		}
	}()
}

type evalCaseClaim struct {
	id, agent, traceParent, traceState string
	owner                              api.Scope
	agentVersion, index, attempts      int
	epoch                              int64
	inferenceStarted                   bool
	createdAt                          time.Time
	suite                              wire.AgentSuite
}

// The 90s lease allows a 60s episode, cleanup and a bounded commit. Returning
// to the queue between cases gives other creators a turn on a busy Runtime.
func (s *service) claimEvalCase(ctx context.Context) (*evalCaseClaim, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var c evalCaseClaim
	var raw, tenant []byte
	err := s.db.QueryRowContext(ctx, `WITH pick AS (
		SELECT j.id,u.subject FROM agent_eval_jobs j JOIN users u ON u.id=j.user_id
		WHERE NOT u.erasing AND u.tenant_id=sha256(j.tenant_subject) AND
			(j.status='QUEUED' OR (j.status='RUNNING' AND j.lease_expires_at<=clock_timestamp()))
		ORDER BY j.updated_at,j.id LIMIT 1 FOR UPDATE OF j SKIP LOCKED
	), claimed AS (
		UPDATE agent_eval_jobs j SET status='RUNNING',lease_epoch=j.lease_epoch+1,
			lease_expires_at=clock_timestamp()+interval '90 seconds',attempts=j.attempts+1,updated_at=clock_timestamp()
		FROM pick WHERE j.id=pick.id RETURNING j.*,pick.subject
	)
	SELECT j.id,j.tenant_subject,j.subject,j.agent_id,j.agent_version,j.lease_epoch,j.attempts,
		jsonb_array_length(j.case_results),j.suite_version,j.suite_sha256,j.total,v.cases,
		j.trace_parent,j.trace_state,j.created_at FROM claimed j JOIN evolution_agent_suites v
		ON v.user_id=j.user_id AND v.agent_id=j.agent_id AND v.version=j.suite_version AND v.digest=j.suite_sha256`).
		Scan(&c.id, &tenant, &c.owner.UserID, &c.agent, &c.agentVersion, &c.epoch, &c.attempts,
			&c.index, &c.suite.Version, &c.suite.Digest, &c.suite.CaseCount, &raw, &c.traceParent, &c.traceState, &c.createdAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	c.owner.TenantID = string(tenant)
	if json.Unmarshal(raw, &c.suite.Cases) != nil {
		c.suite.Cases = nil
	}
	return &c, nil
}

const liveEvalLease = `j.id=$1 AND j.status='RUNNING' AND j.lease_epoch=$2 AND j.lease_expires_at>clock_timestamp()`
const liveEvalCreator = `EXISTS(SELECT FROM users u JOIN agent_definitions a ON a.owner_user_id=u.id
	WHERE u.id=j.user_id AND NOT u.erasing AND u.tenant_id=sha256(j.tenant_subject)
	AND a.id=j.agent_id AND a.status='ACTIVE' AND a.visibility IN ('PRIVATE','PUBLIC') AND a.latest_version=j.agent_version)`

func (s *service) evalLeaseValid(ctx context.Context, c evalCaseClaim) error {
	if !evalCreator(c.owner, c.agent) {
		return api.ErrForbidden
	}
	if err := s.guardOrgRole(ctx, c.owner, "member"); err != nil {
		return err
	}
	var valid bool
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM agent_eval_jobs j WHERE `+liveEvalLease+` AND `+liveEvalCreator+`)`, c.id, c.epoch).Scan(&valid)
	if err != nil {
		return err
	}
	if !valid {
		return api.ErrConflict
	}
	return nil
}

// Losing the lease, cancellation, revocation and a newly published blueprint
// must invalidate any in-flight model response before the next receipt.
func (s *service) monitorEvalCase(ctx context.Context, c evalCaseClaim, cancel context.CancelCauseFunc, done chan<- struct{}) {
	defer close(done)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			probe, stop := context.WithTimeout(ctx, 3*time.Second)
			err := s.evalLeaseValid(probe, c)
			stop()
			if err != nil {
				cancel(err)
				return
			}
		}
	}
}

func (s *service) executeEvalCase(ctx context.Context, clients *clients, c evalCaseClaim) error {
	ctx = telemetry.Restore(ctx, c.traceParent, c.traceState)
	if c.attempts > 3 {
		return s.endEvalCase(ctx, c, "retry_exhausted")
	}
	if !evalCreator(c.owner, c.agent) {
		return s.endEvalCase(ctx, c, "access_revoked")
	}
	cases, err := c.suite.TargetedCases()
	if err != nil || c.index >= len(cases) {
		return s.endEvalCase(ctx, c, "suite_invalid")
	}
	var selected eval.Case
	if json.Unmarshal(cases[c.index], &selected) != nil {
		return s.endEvalCase(ctx, c, "suite_invalid")
	}
	if err := s.evalLeaseValid(ctx, c); err != nil {
		return s.evalLeaseError(ctx, c, err)
	}
	snap, err := s.agents.Get(ctx, c.owner, c.agent, c.agentVersion)
	if err != nil {
		return s.evalLeaseError(ctx, c, err)
	}
	if snap.Definition.OwnerUserID != c.owner.UserID {
		return s.endEvalCase(ctx, c, "access_revoked")
	}
	deadline, stop := context.WithTimeout(ctx, time.Minute)
	defer stop()
	work, cancel := context.WithCancelCause(deadline)
	done := make(chan struct{})
	go s.monitorEvalCase(work, c, cancel, done)
	result := s.runCreatorTrial(work, clients, c, snap, selected)
	c.inferenceStarted = result.Steps > 0
	cause := context.Cause(work)
	cancel(nil)
	<-done
	// A probe's own deadline is a transient storage error, not a measured
	// one-minute timeout of the trial.
	if cause != nil && deadline.Err() == nil {
		return s.evalLeaseError(ctx, c, cause)
	}
	return s.finishEvalCase(ctx, c, result)
}

func (s *service) finishEvalCase(ctx context.Context, c evalCaseClaim, result wire.AgentEvalCaseResult) error {
	if ctx.Err() != nil && result.Status != "PASSED" && result.Status != "FAILED" {
		return s.endEvalCase(ctx, c, "")
	}
	// A drain racing the final grade should not force another paid trial.
	// Detach only the bounded authorization and commit, never inference.
	ctx, stop := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer stop()
	if err := s.evalLeaseValid(ctx, c); err != nil {
		return s.evalLeaseError(ctx, c, err)
	}
	return s.commitEvalCase(ctx, c, result)
}

func (s *service) evalLeaseError(ctx context.Context, c evalCaseClaim, err error) error {
	switch {
	case ctx.Err() != nil:
		return s.endEvalCase(ctx, c, "")
	case errors.Is(err, api.ErrConflict):
		return s.endEvalCase(ctx, c, "agent_changed")
	case errors.Is(err, api.ErrForbidden), errors.Is(err, api.ErrUnauthorizedForAgent):
		return s.endEvalCase(ctx, c, "access_revoked")
	default:
		return err // keep the lease until expiry on transient database errors
	}
}

func (s *service) endEvalCase(ctx context.Context, c evalCaseClaim, code string) error {
	cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer stop()
	_, err := s.db.ExecContext(cleanup, `UPDATE agent_eval_jobs j SET status=CASE WHEN $3='' THEN 'QUEUED' ELSE 'FAILED' END,
		failure_code=$3,updated_at=clock_timestamp(),lease_expires_at=NULL,
		attempts=CASE WHEN $3='' AND NOT $4 THEN attempts-1 ELSE attempts END WHERE `+liveEvalLease, c.id, c.epoch, code, c.inferenceStarted)
	return err
}

func (s *service) commitEvalCase(ctx context.Context, c evalCaseClaim, r wire.AgentEvalCaseResult) error {
	encoded, err := json.Marshal(r)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	res, err := s.db.ExecContext(ctx, `UPDATE agent_eval_jobs j SET
		case_results=case_results || jsonb_build_array($3::jsonb),
		passed=passed+($4='PASSED')::int,failed=failed+($4='FAILED')::int,errors=errors+($4='ERROR')::int,
		status=CASE WHEN $5::int+1=total THEN 'COMPLETED' ELSE 'QUEUED' END,
		lease_expires_at=NULL,attempts=0,updated_at=clock_timestamp()
		WHERE `+liveEvalLease+` AND jsonb_array_length(case_results)=$5 AND `+liveEvalCreator, c.id, c.epoch, string(encoded), r.Status, c.index)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err == nil && n == 0 {
		return s.endEvalCase(ctx, c, "agent_changed")
	}
	return err
}
