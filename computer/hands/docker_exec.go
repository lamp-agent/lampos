package hands

import (
	"bytes"
	"context"
	_ "embed"
	"errors"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
)

//go:embed docker_exec.py
var dockerExecSupervisor string

// superviseExec keeps a dedicated guest control pipe open after delivering
// stdin. An ordinary disconnect leaves the in-guest deadline authoritative.
// Owner cancellation gets a bounded opportunity to receive the guest's ACK
// before the local Docker client is terminated.
func (d *Docker) superviseExec(ctx context.Context, data []byte, limit int, args []string) (wire.Result, error) {
	if err := ctx.Err(); err != nil {
		return wire.Result{}, BeforeDispatch(err)
	}
	transport, stop := context.WithCancel(context.WithoutCancel(ctx))
	defer stop()
	cmd := d.local(transport, args...)
	out := &sink{limit: limit}
	diag := &execDiagnostic{prefix: sink{limit: limit + completionSize}}
	cmd.Stdout, cmd.Stderr, cmd.WaitDelay = out, diag, time.Second
	in, err := cmd.StdinPipe()
	if err != nil {
		return wire.Result{}, BeforeDispatch(ErrUnavailable)
	}
	if err := cmd.Start(); err != nil {
		in.Close()
		return wire.Result{}, BeforeDispatch(errors.Join(ErrUnavailable, ctx.Err()))
	}

	done := make(chan struct{})
	unwatch := context.AfterFunc(ctx, func() {
		if errors.Is(context.Cause(ctx), api.ErrRunCanceled) {
			timer := time.NewTimer(3 * time.Second)
			defer timer.Stop()
			select {
			case <-done:
				return
			case <-timer.C:
			}
		}
		stop()
	})
	defer unwatch()

	inputDone := make(chan struct{})
	go func() {
		defer close(inputDone)
		defer in.Close()
		if len(data) != 0 {
			if _, err := in.Write(data); err != nil {
				return
			}
		}
		select {
		case <-ctx.Done():
			if errors.Is(context.Cause(ctx), api.ErrRunCanceled) {
				_, _ = in.Write([]byte{'C'})
			}
		case <-done:
		}
	}()
	err = cmd.Wait()
	close(done)
	<-inputDone
	if err == nil && bytes.Equal(diag.tail, []byte("\nLAMP-STOP:ACK\n")) {
		return wire.Result{}, api.ErrRunCanceled
	}
	if err == nil {
		result, confirmErr := diag.result(out, 0)
		if confirmErr == nil {
			return result, nil
		}
	}
	if errors.Is(context.Cause(ctx), api.ErrRunCanceled) {
		return wire.Result{}, errors.Join(ErrCancellationUnconfirmed, api.ErrRunCanceled)
	}
	if ctx.Err() != nil {
		return wire.Result{}, ctx.Err()
	}
	return wire.Result{}, ErrUnavailable
}
