package contracts

import (
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
)

func TestInboxMetricsDenominators(t *testing.T) {
	now := time.Date(2026, 7, 2, 10, 30, 0, 0, time.FixedZone("fixture", 8*60*60))
	var m api.InboxMetrics
	add := func(kind, status, outcome string, n int64) {
		t.Helper()
		g := InboxGroup{Action: kind, Status: status, Execution: outcome}
		if err := g.Count(&m, n); err != nil {
			t.Fatal(err)
		}
	}
	add("", api.InboxDismissed, "", 5)
	add(api.CalendarPrep, api.InboxExpired, "", 7)
	add(api.CalendarPrep, api.InboxPendingApproval, "", 11)
	if got := FinishInboxMetrics(m, now); got.Proposed != 18 || got.InfoOnly != 5 || got.AdoptionRate != nil || got.VerifiedRate != nil || got.AsOf.Location() != time.UTC || got.AsOf.Sub(got.WindowStart) != 720*time.Hour {
		t.Fatal("silent items or reports counted as decisions")
	}
	add("foreground_task", api.InboxDismissed, "", 1)
	if got := FinishInboxMetrics(m, now); got.AdoptionRate == nil || *got.AdoptionRate != 0 || got.VerifiedRate != nil {
		t.Fatal("an explicit dismissal is distinct from no decisions")
	}
	add(api.CalendarPrep, api.InboxApproved, api.PrepQueued, 1)
	add("connector_action", api.InboxApproved, "", 1)
	if got := FinishInboxMetrics(m, now); got.AdoptionRate == nil || *got.AdoptionRate != 2.0/3 || got.VerifiedRate != nil {
		t.Fatal("queued and untracked approvals cannot verify an effect")
	}
	add(api.CalendarPrep, api.InboxApproved, api.PrepUncertain, 1)
	if got := FinishInboxMetrics(m, now); got.VerifiedRate == nil || *got.VerifiedRate != 0 {
		t.Fatal("an unresolved result cannot disappear from the denominator")
	}
	if !errors.Is(CheckMetricsOwner(api.Scope{TenantID: "app.external", UserID: "owner"}), api.ErrForbidden) {
		t.Fatal("business scope admitted")
	}
}
