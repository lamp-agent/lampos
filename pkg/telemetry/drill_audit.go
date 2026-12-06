package telemetry

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"sync/atomic"

	"github.com/lamp-agent/lampos/api/traffic"
)

type drillAuditKey struct{}

type DrillAudit struct {
	stream *auditStream
	owner  traffic.Compartment
	failed atomic.Bool
}

// WithDrillAudit opens a new private, short-lived segment. A drill cannot
// select its path or borrow the process-wide audit sink.
func WithDrillAudit(ctx context.Context) (context.Context, *DrillAudit, error) {
	owner, ok := traffic.FromContext(ctx)
	if !ok || owner.Class != traffic.DrillShadow || owner.Validate() != nil {
		return ctx, nil, traffic.ErrChaosOnRealUserForbidden
	}
	dir, err := os.MkdirTemp("", "lamp-drill-audit-")
	if err != nil {
		return ctx, nil, err
	}
	s := &auditStream{dir: dir, service: "lamp-drill"}
	if err = s.open(); err != nil {
		os.RemoveAll(dir)
		return ctx, nil, err
	}
	a := &DrillAudit{stream: s, owner: owner}
	return context.WithValue(ctx, drillAuditKey{}, a), a, nil
}

func privateDrillAudit(ctx context.Context) *DrillAudit {
	owner, ok := traffic.FromContext(ctx)
	if !ok || owner.Class != traffic.DrillShadow {
		return nil
	}
	a, _ := ctx.Value(drillAuditKey{}).(*DrillAudit)
	if a == nil || a.owner != owner {
		return nil
	}
	return a
}

// Inspect verifies the exact segment and counts host-produced events of the
// requested kind. The digest held by this local inspector is not a WORM seal.
func (a *DrillAudit) Inspect(kind string) (int, error) {
	s := a.stream
	s.mu.Lock()
	defer s.mu.Unlock()
	if a.failed.Load() || s.closed || s.file == nil || s.seq > 256 {
		return 0, errors.New("drill audit unavailable")
	}
	f, err := os.Open(s.file.Name())
	if err != nil {
		return 0, err
	}
	defer f.Close()
	if err := VerifyAuditSegment(f, s.previous); err != nil {
		return 0, err
	}
	if _, err = f.Seek(0, io.SeekStart); err != nil {
		return 0, err
	}
	count := 0
	rows := bufio.NewScanner(f)
	for rows.Scan() {
		var event auditEvent
		if err := json.Unmarshal(rows.Bytes(), &event); err != nil {
			return 0, err
		}
		if event.Event == kind {
			count++
		}
	}
	return count, rows.Err()
}

func (a *DrillAudit) Close() error {
	a.stream.close()
	return os.RemoveAll(a.stream.dir)
}
