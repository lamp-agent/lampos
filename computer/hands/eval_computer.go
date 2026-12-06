package hands

import (
	"context"
	"encoding/json"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
)

type evalComputerDriver interface {
	OperateEvaluation(context.Context, Resource, wire.DesktopRequest) (json.RawMessage, error)
}

func (s *Service) EvalComputer(parent context.Context, owner api.Scope, q wire.DesktopRequest) (json.RawMessage, error) {
	backend, ok := s.driver.(evalComputerDriver)
	if !ok {
		return nil, ErrUnavailable
	}
	if q.EvalComputerTool() == "" || q.OperationID != "" || q.TimeoutMS != 0 || q.SessionKind != "" || q.SessionTitle != "" {
		return nil, api.ErrInvalid
	}
	// The run selects the evaluation sandbox. The guest sees only the session
	// binding and ordinary desktop operands, without a production job identity.
	op := q
	op.RunID = ""
	if err := validateDesktopInput(op); err != nil {
		return nil, err
	}
	ctx, cancel, err := s.deadline(parent, 0)
	if err != nil {
		return nil, err
	}
	defer cancel()
	e, done, err := s.acquireEval(ctx, owner, q.SessionID, q.RunID, useEval)
	if err != nil {
		return nil, err
	}
	defer done()
	out, err := localResult(ctx, s.local, "operate_evaluation", func(ctx context.Context) (json.RawMessage, error) {
		return backend.OperateEvaluation(ctx, e.ref, op)
	})
	if err != nil && ctx.Err() != nil {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		_ = s.dropEval(cleanup, e)
	}
	return out, err
}
