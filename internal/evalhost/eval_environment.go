package evalhost

import (
	"context"
	"database/sql"
	"errors"
	"os"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/gateway"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/lifecycle"
)

// EvalEnvironment owns the optional external CLI catalog separately from the
// trial backend. Arena and CLI drivers share the same model and policy selection.
type EvalEnvironment struct {
	*gateway.EvalEnvironment
	agentDB *sql.DB
}

func OpenEvalEnvironment(ctx context.Context, config, backend string) (*EvalEnvironment, error) {
	env, err := gateway.OpenEvalEnvironment(ctx, config, backend)
	if err != nil {
		return nil, err
	}
	return &EvalEnvironment{EvalEnvironment: env}, nil
}

func (e *EvalEnvironment) Close() error {
	err := e.EvalEnvironment.Close()
	if e.agentDB != nil {
		err = errors.Join(err, e.agentDB.Close())
	}
	return err
}

func (e *EvalEnvironment) Native() *NativeEvalDriver {
	return &NativeEvalDriver{TrialDriver: e.Trial}
}

// SelectAgent freezes the authorized source version before starting the matrix.
// Evaluation never changes the source user's binding or opens its primary.
func (e *EvalEnvironment) SelectAgent(ctx context.Context, id string, version int) (eval.AgentTarget, error) {
	owner := api.Scope{TenantID: os.Getenv("LAMP_EVAL_TENANT_ID"), UserID: os.Getenv("LAMP_EVAL_USER_ID")}
	if os.Getenv("LAMP_EVAL_AGENT_DSN") != "" && (owner.TenantID == "" || owner.UserID == "") {
		return eval.AgentTarget{}, errors.New("reading an external agent registry requires LAMP_EVAL_TENANT_ID and LAMP_EVAL_USER_ID")
	}
	if owner.TenantID == "" && owner.UserID == "" {
		owner = api.Scope{TenantID: "standalone", UserID: "local"}
	}
	if err := owner.Validate(); err != nil {
		return eval.AgentTarget{}, err
	}
	if !api.ValidAgentID(id) || version < 0 {
		return eval.AgentTarget{}, api.ErrInvalid
	}
	var catalog registry.Store
	var opened *sql.DB
	externalDSN := os.Getenv("LAMP_EVAL_AGENT_DSN")
	switch {
	case externalDSN != "":
		driver := os.Getenv("LAMP_EVAL_AGENT_DRIVER")
		if driver == "" {
			driver = "postgres"
		}
		if driver != "postgres" {
			return eval.AgentTarget{}, errors.New("LAMP_EVAL_AGENT_DRIVER must be postgres")
		}
		db, err := sql.Open(driver, externalDSN)
		if err != nil {
			return eval.AgentTarget{}, errors.New("invalid agent catalog database configuration")
		}
		if err = lifecycle.CheckSchema(ctx, db, driver); err != nil {
			db.Close()
			return eval.AgentTarget{}, err
		}
		opened = db
		catalog = registry.NewPostgres(db)
	case e.Trial.Options.TrialDB != nil:
		if err := lifecycle.CheckSchema(ctx, e.Trial.Options.TrialDB, "postgres"); err != nil {
			return eval.AgentTarget{}, err
		}
		catalog = registry.NewPostgres(e.Trial.Options.TrialDB)
		seeds, err := registry.Builtins()
		if err != nil {
			return eval.AgentTarget{}, err
		}
		if err = catalog.Seed(ctx, seeds); err != nil {
			return eval.AgentTarget{}, err
		}
	default:
		catalog = store.NewMemory().AgentRegistry()
	}
	target, err := e.SelectCatalogAgent(ctx, catalog, owner, id, version)
	if err != nil {
		if opened != nil {
			_ = opened.Close()
		}
		return eval.AgentTarget{}, err
	}
	if e.agentDB != nil {
		_ = e.agentDB.Close()
	}
	e.agentDB = opened
	return target, nil
}
