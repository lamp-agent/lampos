package telemetry

import (
	"context"
	"errors"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"go.opentelemetry.io/otel/metric"
)

// RecordCanonicalWriteFailure recognizes a read-only primary at a real durable
// write boundary. Owner provenance is also checked for background workers.
func RecordCanonicalWriteFailure(ctx context.Context, owner api.Scope, err error) {
	if err == nil || defcon.Process() == nil || ctx.Err() != nil || privateTelemetry(ctx) {
		return
	}
	scope, e := traffic.ForOwner(owner.TenantID, owner.UserID)
	if e != nil || scope.Class != traffic.Live {
		return
	}
	var pg interface{ SQLState() string }
	if errors.As(err, &pg) && pg.SQLState() == "25006" {
		defcon.Report(ctx, defcon.Sample{Critical: true})
	}
}

func AuditDefconTransition(ctx context.Context, s defcon.Snapshot, a defcon.Action) {
	switch a {
	case defcon.Vote, defcon.Manual, defcon.Auto, "synchronized", "control_unavailable":
		audit(ctx, auditEvent{Event: "resilience_defcon", Reason: string(a), Defcon: &auditDefconState{s.Level, s.Automatic, s.Manual, s.Revision, s.Unavailable}})
	}
}

type auditDefconState struct {
	Level       defcon.Level `json:"level"`
	Automatic   defcon.Level `json:"automatic"`
	Manual      bool         `json:"manual"`
	Revision    uint64       `json:"revision"`
	Unavailable bool         `json:"control_unavailable,omitempty"`
}

func registerDefconGauge(meter metric.Meter) error {
	g, err := meter.Int64ObservableGauge("lamp_resilience_defcon_level", metric.WithDescription("Effective platform degradation level on this replica"))
	if err != nil {
		return err
	}
	_, err = meter.RegisterCallback(func(ctx context.Context, o metric.Observer) error {
		o.ObserveInt64(g, int64(defcon.Current()))
		return nil
	}, g)
	return err
}
