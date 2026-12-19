package contracts

import (
	"context"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
)

// The caller supplies a child ID so a retried fork cannot create a second branch.
type LineageStore interface {
	ForkSession(context.Context, api.Scope, string, string, uint64) (harness.Session, error)
	RewindSession(context.Context, api.Scope, string, uint64) (harness.Session, error)
}

// TimelinePointReader validates a conversation target against the retained
// lineage. A redo can select a retained future event until a new append diverges.
type TimelinePointReader interface {
	CheckTimelinePoint(context.Context, api.Scope, string, uint64, bool) error
}

func TimelineEligible(s harness.Session) bool {
	return s.AppID == "" && s.ParentSessionID == "" && s.DelegationCeiling == "" && s.Topology != "GROUP" && !strings.HasPrefix(s.Owner.TenantID, "app.")
}
