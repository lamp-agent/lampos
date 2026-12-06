package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/computer/edge/exec"
	"github.com/lamp-agent/lampos/computer/edge/transport"
	"github.com/lamp-agent/lampos/computer/edge/workspace"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

type deviceMount struct {
	workspace     *workspace.Workspace
	verifier      *identity.EdgeVerifier
	caps          edge.Capabilities
	owner         api.Scope
	device, mount string
	profile       string
	out           io.Writer
	outputMu      sync.Mutex
}

func (d *deviceMount) permits(owner api.Scope, device, mount, operation string, port int) bool {
	return owner == d.owner && device == d.device && mount == d.mount && d.caps.Allows(operation, port)
}

func (d *deviceMount) execute(ctx context.Context, q edge.Request) (edge.Response, error) {
	if !d.permits(q.Owner, q.DeviceID, q.MountID, q.Operation, q.Port) {
		return edge.Response{}, api.ErrForbidden
	}
	switch q.Operation {
	case edge.List, edge.Read, edge.Write, edge.Delete:
		result, err := d.workspace.Execute(ctx, q)
		if err == nil && result.Checkpoint != nil {
			d.outputMu.Lock()
			fmt.Fprintf(d.out, "Saved edit checkpoint %s for session %s. Use lamp-edge restore with --mutation %s to review it.\n", result.Checkpoint.ID, q.SessionID, result.Checkpoint.ID)
			d.outputMu.Unlock()
		}
		return result, err
	case edge.Preview:
		// Each subsequent HTTP/WebSocket connection presents its own preview grant.
		_, err := d.verifier.VerifyEdgePassport(q)
		return edge.Response{}, err
	case edge.Exec:
		return d.executeCommand(ctx, q)
	default:
		return edge.Response{}, api.ErrForbidden
	}
}

func (d *deviceMount) executeCommand(ctx context.Context, q edge.Request) (edge.Response, error) {
	c, err := d.verifier.VerifyEdgePassport(q)
	if err != nil || q.ApprovalID == "" || c.EdgeApprovalID != q.ApprovalID {
		return edge.Response{}, api.ErrForbidden
	}
	ctx, cancel := context.WithDeadline(ctx, c.VerifiedDeadline())
	defer cancel()
	root, err := d.workspace.OpenExecRoot(q)
	if err != nil {
		return edge.Response{}, err
	}
	defer root.Close()
	if err = ctx.Err(); err != nil {
		return edge.Response{}, err
	}
	if err = reserveCommand(d.profile, q); err != nil {
		return edge.Response{}, err
	}
	telemetry.AuditEdgeReceipt(ctx, q.ArgumentsDigest())
	result, err := edgeexec.Run(ctx, root, q.Argv, q.Cwd, time.Second*time.Duration(q.TimeoutSeconds))
	if err != nil {
		return edge.Response{}, err
	}
	return edge.Response{Stdout: result.Stdout, Stderr: result.Stderr, ExitCode: result.ExitCode, Truncated: result.StdoutTruncated || result.StderrTruncated}, nil
}

// Reserve the stable tool call before any local process starts. A new passport,
// connection or lease epoch cannot repeat an effect after a lost reply or crash.
func reserveCommand(profile string, q edge.Request) error {
	key, err := json.Marshal([]string{q.Owner.TenantID, q.Owner.UserID, q.DeviceID, q.MountID, q.SessionID, q.RunID, q.ToolCallID})
	if err != nil {
		return err
	}
	name := fmt.Sprintf("exec-%x.json", sha256.Sum256(key))
	if err = savePrivate(profile, name, q.ArgumentsDigest()); errors.Is(err, os.ErrExist) {
		return api.ErrConflict
	}
	return err
}

func (d *deviceMount) openPreview(ctx context.Context, q edge.PreviewStream) (net.Conn, error) {
	if !d.permits(q.Owner, q.DeviceID, q.MountID, edge.Preview, q.Port) {
		return nil, api.ErrForbidden
	}
	c, err := d.verifier.VerifyEdgePreview(q)
	if err != nil {
		return nil, err
	}
	return transport.DialLocalPreview(ctx, q.Port, c.VerifiedDeadline())
}
