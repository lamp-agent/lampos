package contracts

import (
	"context"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
)

// InboxMetricsStore is optional. An older store can still serve the inbox
// without exposing an incomplete first-page approximation as a metric.
type InboxMetricsStore interface {
	InboxMetrics(context.Context, api.Scope) (api.InboxMetrics, error)
}

const InboxMetricsWindow = 30 * 24 * time.Hour

func CheckMetricsOwner(owner api.Scope) error {
	if err := owner.Validate(); err != nil {
		return err
	}
	if !LiveAccounting(owner) || strings.HasPrefix(owner.TenantID, "app.") {
		return api.ErrForbidden
	}
	return nil
}

// InboxGroup contains only owner-authorized counts. The empty action kind
// distinguishes a dismissed report from a declined proposal.
type InboxGroup struct {
	Action, Status, Execution string
	Conflict                  bool
}

func (g InboxGroup) Count(m *api.InboxMetrics, n int64) error {
	if g.Action == "" {
		if g.Status != api.InboxInfoOnly && g.Status != api.InboxDismissed {
			return api.ErrInvalid
		}
		m.InfoOnly += n
		return nil
	}
	switch g.Status {
	case api.InboxPendingApproval:
		m.Pending += n
	case api.InboxExpired:
		m.Expired += n
	case api.InboxDismissed:
		m.Dismissed += n
	case api.InboxApproved:
		m.Approved += n
		if g.Action != api.CalendarPrep {
			return nil
		}
		switch g.Execution {
		case api.PrepQueued:
			m.Queued += n
		case api.PrepVerified:
			m.Verified += n
		case api.PrepUncertain:
			m.Uncertain += n
		case api.PrepStale:
			m.Stale += n
			if g.Conflict {
				m.Conflicts += n
			}
		case api.PrepFailed:
			m.Failed += n
		default:
			return api.ErrInvalid
		}
	default:
		return api.ErrInvalid
	}
	return nil
}

// A completed foreground task alone cannot prove an external effect.
// Only the calendar workflow has a deterministic readback contract.
func FinishInboxMetrics(m api.InboxMetrics, now time.Time) api.InboxMetrics {
	m.AsOf = now.UTC()
	m.WindowStart = m.AsOf.Add(-InboxMetricsWindow)
	m.Proposed = m.Pending + m.Approved + m.Dismissed + m.Expired
	m.CalendarApproved = m.Queued + m.Verified + m.Uncertain + m.Stale + m.Failed
	rate := func(n, d int64) *float64 {
		if d == 0 {
			return nil
		}
		r := float64(n) / float64(d)
		return &r
	}
	m.AdoptionRate = rate(m.Approved, m.Approved+m.Dismissed)
	m.VerifiedRate = rate(m.Verified, m.CalendarApproved-m.Queued)
	return m
}
