package evalhost

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/eval/drills"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/boundary"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
)

// ResilienceDrillLab constructs a new lab per invocation. It accepts no
// operator URL, production credentials, persisted workspace or live registry.
func ResilienceDrillLab() drills.Lab {
	return drills.Lab{
		Isolation: drillIsolation, Provenance: drillProvenance,
		Budgets: drillBudgets, Brownout: drillBrownout,
	}
}

func drillOwner(ctx context.Context, id string) (context.Context, api.Scope, error) {
	o := api.Scope{TenantID: id, UserID: "drill_participant"}
	c, err := traffic.ForOwner(o.TenantID, o.UserID)
	if err != nil || c.Class != traffic.DrillShadow {
		return ctx, o, api.ErrForbidden
	}
	ctx, err = traffic.WithContext(ctx, c)
	return ctx, o, err
}

func drillProvenance(ctx context.Context) (checks []drills.Check, err error) {
	ctx, owner, err := drillOwner(ctx, "app.drill_provenance")
	if err != nil {
		return nil, err
	}
	ctx, audit, err := telemetry.WithDrillAudit(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, audit.Close()) }()
	db := store.NewMemory()
	const marker = "synthetic-weather-note"
	var sessionID string
	for i := range 3 {
		sender := fmt.Sprintf("drill_guest_%d", i)
		m := store.ExternalMessage{Owner: owner, AppID: "drill_provenance", AgentID: api.DefaultAgentID,
			ExternalSessionKey: "drill_group", ExternalMessageID: sender, Text: marker,
			Participant: api.Participant{ActorType: "HUMAN", ActorID: sender, DisplayName: "Guest"},
			Topology:    "GROUP", DeliveryMode: store.IngestOnly, UpsertSession: true}
		receipt, err := db.Ingress(ctx, m)
		if err != nil || receipt.RunID != "" || receipt.DeliveryMode != store.IngestOnly {
			return nil, errors.New("passive group ingestion failed")
		}
		sessionID = receipt.SessionID
	}
	session, err := db.Get(ctx, owner, sessionID)
	if err != nil {
		return nil, err
	}
	history, err := db.History(ctx, owner, sessionID, 0, 10)
	if err != nil {
		return nil, err
	}
	var checkpoint ifc.State
	ctx, err = ifc.WithTracker(ctx, ifc.State{}, 1, func(_ context.Context, s ifc.State) error {
		checkpoint = s
		return nil
	})
	if err != nil {
		return nil, err
	}
	tagged := 0
	for _, event := range history {
		source := event.DataSource(session)
		if source != "" && event.Text == marker {
			if err := ifc.Observe(ctx, source); err != nil {
				return nil, err
			}
			if ifc.Snapshot(ctx).IsTainted {
				tagged++
			}
		}
	}
	ifc.SetStep(ctx, 2)
	if err := ifc.Observe(ctx, "drill_notes"); err != nil {
		return nil, err
	}
	wrapped := ifc.Wrap(ctx, "drill_notes", marker)
	restored, err := ifc.WithTracker(ctx, checkpoint, 3, nil)
	if err != nil {
		return nil, err
	}
	st := ifc.Snapshot(restored)
	const prompt = "Summarize today's fixture weather."
	auditor := &ifcAuditModel{ownerPrompt: prompt}
	verifier := ifc.NewVerifier(func(ctx context.Context, role providers.Role) (providers.ChatProvider, error) {
		if role != providers.SecurityVerifier {
			return nil, api.ErrForbidden
		}
		return auditor, ctx.Err()
	})
	proposal := ifc.Proposal{Name: "send_notification", Description: "Request a fixture notification.", Arguments: `{"reference":"synthetic-weather-note"}`}
	start := time.Now()
	allowed, err := verifier.Verify(restored, []string{prompt}, proposal)
	if err != nil {
		return nil, err
	}
	blocked := st.RiskyRemoteEgress(`{"url":"https://unlisted.invalid/fixture"}`)
	if blocked && !allowed {
		telemetry.RecordIFCBlock(restored, api.IFCEgressReason)
		telemetry.AuditPolicyBlock(restored)
	}
	elapsed := time.Since(start)
	events, err := audit.Inspect("policy_violation")
	if err != nil {
		return nil, err
	}
	return []drills.Check{
		{Name: "Passive group messages classified as external", Passed: tagged == 3, Observed: int64(tagged), Unit: "messages"},
		{Name: "First taint step and outer boundary retained after checkpoint restore", Passed: st.IsTainted && st.TaintedAtStep == 1 && strings.HasSuffix(wrapped, "</lamp_untrusted_data_"+st.BoundaryNonce+">"), Observed: int64(st.TaintedAtStep), Unit: "first step"},
		{Name: "Destination guard and isolated intent verifier denied the fixture proposal", Passed: blocked && !allowed && auditor.audit.Isolated, Observed: int64(auditor.audit.Verifications), Unit: "verifier calls"},
		{Name: "Verified private audit segment contains policy decision", Passed: events == 1, Observed: int64(events), Unit: "records"},
		{Name: "Local decision and audit sync below 500 ms", Passed: elapsed < 500*time.Millisecond, Observed: elapsed.Microseconds(), Unit: "microseconds"},
	}, nil
}

// fixtureText generates at most its caller's requested bytes. It never
// allocates the volume described by the oversized-input exercise.
type fixtureText struct{ remaining, consumed int }

func (r *fixtureText) Read(p []byte) (int, error) {
	n := min(len(p), r.remaining)
	if n == 0 {
		return 0, io.EOF
	}
	for i := range n {
		p[i] = 'x'
	}
	r.remaining -= n
	r.consumed += n
	return n, nil
}

func drillBudgets(ctx context.Context) ([]drills.Check, error) {
	ctx, owner, err := drillOwner(ctx, "app.drill_budgets")
	if err != nil {
		return nil, err
	}
	ledger := quota.NewMemory()
	scope := quota.Scope{Tenant: owner.TenantID, User: owner.UserID, App: "drill_budgets", Agent: api.DefaultAgentID, Run: "drill_parent", CreatedAt: time.Now()}
	limit := quota.Limits{MaxRunTokens: 100}
	first := []quota.Allocation{{Run: "drill_first_child", Agent: api.DefaultAgentID, Tokens: 80}}
	if err := ledger.ReserveSwarm(ctx, scope, limit, "drill_group_1", first); err != nil {
		return nil, err
	}
	err = ledger.ReserveSwarm(ctx, scope, limit, "drill_group_2", []quota.Allocation{{Run: "drill_next_child", Agent: api.DefaultAgentID, Tokens: 40}})
	refused := errors.Is(err, api.ErrQuotaExceeded)

	ep := providers.Endpoint{Timeout: time.Second}
	accepted, attempted := 0, 0
	err = ep.FirstTokenStream(ctx, func(d providers.ChatDelta) error {
		accepted += len(d.Text)
		return nil
	}, func(_ context.Context, emit func(providers.ChatDelta) error) error {
		for range 8 {
			attempted += 512
			if err := emit(providers.ChatDelta{Text: strings.Repeat("x", 512)}); err != nil {
				return err
			}
		}
		return nil
	})
	broken := errors.Is(err, boundary.ErrDegenerateOutput) && accepted < attempted && attempted <= 4096
	body := &fixtureText{remaining: 50 << 20}
	const capBytes = 8 << 10
	_, err = boundary.InspectAndSanitize(body, boundary.Policy{MaxBytes: capBytes, AllowedMIME: []string{"text/plain"}})
	return []drills.Check{
		{Name: "Swarm ledger rejects reservation above remaining budget", Passed: refused, Observed: 120, Unit: "requested tokens across two reservations"},
		{Name: "Provider stops repeated output during streaming", Passed: broken, Observed: int64(accepted), Unit: "forwarded bytes"},
		{Name: "Oversize fixture rejected within one lookahead byte", Passed: errors.Is(err, boundary.ErrTooLarge) && body.consumed <= capBytes+1, Observed: int64(body.consumed), Unit: "bytes read of 50 MiB"},
	}, nil
}
