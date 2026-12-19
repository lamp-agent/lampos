package gateway

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/api/evolution/controlrpc"
	"github.com/lamp-agent/lampos/gateway/agenteval"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

func (s *service) createAgentEvalJob(ctx context.Context, o api.Scope, agent string, in wire.AgentEvalJobInput) (wire.AgentEvalJob, error) {
	return agentEvalCall[wire.AgentEvalJob](ctx, s, evalRequest{Owner: o, AgentID: agent, Action: "job-create", Job: &in})
}

func (s *service) getAgentEvalJob(ctx context.Context, o api.Scope, agent, id string) (wire.AgentEvalJob, error) {
	return agentEvalCall[wire.AgentEvalJob](ctx, s, evalRequest{Owner: o, AgentID: agent, Action: "job-get", ID: id})
}

func (s *service) listAgentEvalJobs(ctx context.Context, o api.Scope, agent string) ([]wire.AgentEvalJob, error) {
	return agentEvalCall[[]wire.AgentEvalJob](ctx, s, evalRequest{Owner: o, AgentID: agent, Action: "job-list"})
}

func (s *service) cancelAgentEvalJob(ctx context.Context, o api.Scope, agent, id string) error {
	_, err := agentEvalCall[struct{}](ctx, s, evalRequest{Owner: o, AgentID: agent, Action: "job-cancel", ID: id})
	return err
}

// Both a combined process and split ingress use the authenticated Eval RPC
// contract. Only Runtime owns the repository and model clients.
func agentEvalCall[T any](ctx context.Context, s *service, q evalRequest) (T, error) {
	var result T
	if _, ok := appCaller(ctx); ok {
		return result, api.ErrForbidden
	}
	out, err := s.evalCall(ctx, q)
	if err != nil {
		return result, err
	}
	if typed, ok := out.(T); ok {
		return typed, nil
	}
	raw, ok := out.(json.RawMessage)
	if !ok || len(raw) > 1<<20 || json.Unmarshal(raw, &result) != nil {
		return result, errEvalUnavailable
	}
	return result, nil
}

func evalCreator(owner api.Scope, agent string) bool {
	return owner.Validate() == nil && liveTicketOwner(owner) && !strings.HasPrefix(owner.TenantID, "app.") &&
		api.ValidAgentID(agent) && !api.IsSystemAgentID(agent) && agent != api.DefaultAgentID
}

func validAgentEvalJob(in *wire.AgentEvalJobInput) bool {
	return in != nil && controlrpc.ValidUUID(in.OperationID) && in.AgentVersion >= 1 &&
		in.AgentVersion <= 1<<31-1 && controlrpc.ValidSuiteReference(in.SuiteVersion, in.SuiteSHA256)
}

const evalJobColumns = `id,agent_id,agent_version,suite_version,suite_sha256,status,total,
		passed,failed,errors,failure_code,created_at,updated_at`

// Return a job and its immutable grading inputs in the same statement,
// including for INSERT RETURNING and idempotent creation receipts. Only the
// metrics computed from those inputs leave the creator's Runtime.
const evalJobDetails = evalJobColumns + `,case_results,
	(SELECT v.cases FROM evolution_agent_suites v
	 WHERE v.user_id=agent_eval_jobs.user_id AND v.agent_id=agent_eval_jobs.agent_id
	   AND v.version=agent_eval_jobs.suite_version AND v.digest=agent_eval_jobs.suite_sha256
	   AND v.case_count=agent_eval_jobs.total)`

func scanEvalJob(row interface{ Scan(...any) error }, details bool) (wire.AgentEvalJob, error) {
	var job wire.AgentEvalJob
	values := []any{&job.ID, &job.AgentID, &job.AgentVersion, &job.SuiteVersion, &job.SuiteSHA256, &job.Status, &job.Total,
		&job.Passed, &job.Failed, &job.Errors, &job.FailureCode, &job.CreatedAt, &job.UpdatedAt}
	var results, suite []byte
	if details {
		values = append(values, &results, &suite)
	}
	if err := row.Scan(values...); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return job, store.ErrNotFound
		}
		return job, err
	}
	job.Completed = job.Passed + job.Failed + job.Errors
	if details {
		if json.Unmarshal(results, &job.Cases) != nil {
			return wire.AgentEvalJob{}, errEvalUnavailable
		}
		if err := agenteval.ProjectEvalEventMetrics(&job, suite); err != nil {
			return wire.AgentEvalJob{}, err
		}
	}
	return job, nil
}

func (s *service) localAgentEvalJob(ctx context.Context, q evalRequest) (any, error) {
	if !evalCreator(q.Owner, q.AgentID) || q.ActorID != "" || q.ActorType != "" {
		return nil, api.ErrForbidden
	}
	if !s.roles.Harness || s.db == nil || s.shadowOnly {
		return nil, errEvalUnavailable
	}
	if q.Action == "job-create" && !validAgentEvalJob(q.Job) || (q.Action == "job-get" || q.Action == "job-cancel") && !validCallID(q.ID) {
		return nil, api.ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	// Installation or tenant-public visibility never grants access. Lock the
	// active definition across version validation and admission.
	var uid string
	var version int
	err = tx.QueryRowContext(ctx, `SELECT u.id,a.latest_version FROM users u JOIN agent_definitions a ON a.owner_user_id=u.id
		WHERE u.tenant_id=sha256(convert_to($1,'UTF8')) AND u.subject=$2 AND NOT u.erasing
		AND a.id=$3 AND a.status='ACTIVE' AND a.visibility IN ('PRIVATE','PUBLIC') FOR SHARE OF u,a`,
		q.Owner.TenantID, q.Owner.UserID, q.AgentID).Scan(&uid, &version)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, store.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	switch q.Action {
	case "job-create":
		if s.evalJobs == nil {
			return nil, errEvalUnavailable
		}
		job, err := insertAgentEvalJob(ctx, tx, uid, version, q)
		if err != nil {
			return nil, err
		}
		if err := tx.Commit(); err != nil {
			return nil, err
		}
		s.evalJobs.notify()
		return job, nil
	case "job-get":
		return scanEvalJob(tx.QueryRowContext(ctx, "SELECT "+evalJobDetails+`
			FROM agent_eval_jobs WHERE user_id=$1 AND agent_id=$2 AND id=$3 AND tenant_subject=$4`,
			uid, q.AgentID, q.ID, []byte(q.Owner.TenantID)), true)
	case "job-list":
		rows, err := tx.QueryContext(ctx, "SELECT "+evalJobColumns+` FROM agent_eval_jobs
			WHERE user_id=$1 AND agent_id=$2 ORDER BY created_at DESC,id DESC LIMIT 50`, uid, q.AgentID)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		list := []wire.AgentEvalJob{}
		for rows.Next() {
			job, err := scanEvalJob(rows, false)
			if err != nil {
				return nil, err
			}
			list = append(list, job)
		}
		return list, rows.Err()
	case "job-cancel":
		var state string
		err = tx.QueryRowContext(ctx, `SELECT status FROM agent_eval_jobs WHERE user_id=$1 AND agent_id=$2 AND id=$3 FOR UPDATE`, uid, q.AgentID, q.ID).Scan(&state)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, store.ErrNotFound
		}
		if err != nil {
			return nil, err
		}
		if state == "CANCELED" {
			return struct{}{}, nil
		}
		if state != "RUNNING" && state != "QUEUED" {
			return nil, api.ErrConflict
		}
		_, err = tx.ExecContext(ctx, `UPDATE agent_eval_jobs SET status='CANCELED',lease_expires_at=NULL,
			updated_at=clock_timestamp() WHERE id=$1 AND user_id=$2`, q.ID, uid)
		if err != nil {
			return nil, err
		}
		return struct{}{}, tx.Commit()
	}
	return nil, api.ErrInvalid
}

func insertAgentEvalJob(ctx context.Context, tx *sql.Tx, uid string, current int, q evalRequest) (wire.AgentEvalJob, error) {
	in := q.Job
	receipt := func() (wire.AgentEvalJob, error) {
		job, err := scanEvalJob(tx.QueryRowContext(ctx, "SELECT "+evalJobDetails+` FROM agent_eval_jobs
			WHERE user_id=$1 AND agent_id=$2 AND operation_id=$3 AND tenant_subject=$4`,
			uid, q.AgentID, in.OperationID, []byte(q.Owner.TenantID)), true)
		if err == nil && (job.AgentVersion != in.AgentVersion || job.SuiteVersion != in.SuiteVersion || job.SuiteSHA256 != in.SuiteSHA256) {
			return wire.AgentEvalJob{}, api.ErrConflict
		}
		return job, err
	}
	if job, err := receipt(); !errors.Is(err, store.ErrNotFound) {
		return job, err
	}
	if current != in.AgentVersion {
		return wire.AgentEvalJob{}, api.ErrConflict
	}
	parent, state := telemetry.Serialize(ctx)
	job, err := scanEvalJob(tx.QueryRowContext(ctx, `INSERT INTO agent_eval_jobs
		(user_id,tenant_subject,agent_id,agent_version,suite_version,suite_sha256,operation_id,total,trace_parent,trace_state)
		SELECT user_id,$1,agent_id,$2,version,digest,$3,case_count,$4,$5 FROM evolution_agent_suites
		WHERE user_id=$6 AND agent_id=$7 AND version=$8 AND digest=$9
		ON CONFLICT DO NOTHING RETURNING `+evalJobDetails,
		[]byte(q.Owner.TenantID), current, in.OperationID, parent, state, uid, q.AgentID, in.SuiteVersion, in.SuiteSHA256), true)
	if errors.Is(err, store.ErrNotFound) {
		// Another replica can win the same operation or the owner's active slot.
		job, err = receipt()
		if errors.Is(err, store.ErrNotFound) {
			err = api.ErrConflict
		}
	}
	return job, err
}
