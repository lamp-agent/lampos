package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/quota"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

type pageControlledRuns struct {
	*controlledRuns
	store.RunUsageStore
}

type pageMeter struct {
	*artifacts.Repository
	attempts, delivered atomic.Int32
	missing             atomic.Bool
}

func (m *pageMeter) Read(ctx context.Context, owner api.Scope, session string, q artifacts.ReadRequest) (artifacts.Page, error) {
	m.attempts.Add(1)
	p, err := m.Repository.Read(ctx, owner, session, q)
	if err == nil {
		m.delivered.Add(1)
	} else if errors.Is(err, artifacts.ErrNotFound) {
		m.missing.Store(true)
	}
	return p, err
}

// The reader only sees the actual model request. Without intervention it
// requests the same immutable page until the existing model limit is reached.
func TestDurableArtifactProgress(t *testing.T) {
	for _, trial := range []string{"navigate", "edit", "reject", "approve", "limited", "foreign", "revoked"} {
		t.Run(trial, func(t *testing.T) {
			ctx := t.Context()
			db := store.NewMemory()
			owner := api.Scope{TenantID: "test", UserID: "reader"}
			if _, _, err := db.EnsureDot(ctx, owner); err != nil {
				t.Fatal(err)
			}
			agents := db.AgentRegistry()
			v := registry.Version{SystemPrompt: "Read the artifact until the end.", ToolPolicy: registry.ToolPolicy{AlwaysLoadedTools: []string{"read_artifact"}}}
			if _, err := agents.Create(ctx, owner, registry.Definition{ID: "reader", Archetype: registry.Companion, Visibility: registry.Private}, v); err != nil {
				t.Fatal(err)
			}
			if _, err := agents.Install(ctx, owner, "reader", registry.InstallOptions{}); err != nil {
				t.Fatal(err)
			}
			sess, err := db.OpenAgentSession(ctx, owner, "reader", "progress")
			if err != nil {
				t.Fatal(err)
			}
			files := &pageMeter{Repository: artifacts.NewMemoryWithSessions(db)}
			ref, err := files.Put(ctx, owner, sess.ID, "text/plain", []byte("abcdwxyz"))
			if err != nil {
				t.Fatal(err)
			}
			other := api.Scope{TenantID: "other", UserID: "other"}
			_, private, err := db.EnsureDot(ctx, other)
			if err != nil {
				t.Fatal(err)
			}
			secret, err := files.Put(ctx, other, private.ID, "text/plain", []byte("private-data"))
			if err != nil {
				t.Fatal(err)
			}
			makeArgs := func(uri string, offset int) string {
				return fmt.Sprintf(`{"uri":%q,"offset":%d,"limit":4}`, uri, offset)
			}
			calls, hints, waits := 0, 0, 0
			model := scriptModel{next: func(_ context.Context, req providers.ChatRequest, emit func(providers.ChatDelta) error) error {
				calls++
				advance := false
				next := 0
				var uri string
				for _, m := range req.Messages {
					for _, p := range m.Parts {
						if m.StartsUserTurn() && m.TrustLevel == api.TrustedOwner {
							uri, _ = strings.CutPrefix(p.Text, "Read to the end of ")
						}
						if strings.Contains(p.Text, "private-data") {
							return fmt.Errorf("unauthorized bytes reached model")
						}
						if m.TrustLevel == api.TrustedSystem && strings.Contains(p.Text, "same immutable artifact page") {
							hints++
							advance = trial == "navigate"
						}
						if m.Role != api.Tool {
							continue
						}
						// Decode only the visible fixture receipt inside the host envelope.
						pos := strings.IndexByte(p.Text, '{')
						var result struct {
							artifacts.Page
							Status string `json:"status"`
						}
						if pos < 0 || json.NewDecoder(strings.NewReader(p.Text[pos:])).Decode(&result) != nil {
							return fmt.Errorf("missing projected page")
						}
						if result.Status == "REJECTED" || result.Status == "ERROR" {
							return emit(providers.ChatDelta{Text: "stopped", FinishReason: "stop"})
						}
						if m.TrustLevel != api.UntrustedExternal || m.UntrustedSource != "read_artifact" || result.NextOffset == 0 {
							return fmt.Errorf("lost page or its provenance")
						}
						if !result.More {
							return emit(providers.ChatDelta{Text: "end of artifact", FinishReason: "stop"})
						}
						next = int(result.NextOffset)
					}
				}
				offset := 0
				if advance {
					offset = next
				}
				if _, ok := api.ParseArtifactURI(uri); !ok {
					return fmt.Errorf("missing artifact reference")
				}
				c := call(fmt.Sprintf("read%d", calls), "read_artifact", makeArgs(uri, offset))
				if err := emit(providers.ChatDelta{ReadyTools: []providers.ToolDelta{{ToolCall: c}}}); err != nil {
					return err
				}
				return batch(emit, c)
			}}
			tools := int64(7)
			if trial == "limited" {
				tools = 3
			}
			meter := quota.NewMemory()
			worker := func(id string) *DynamicHarness {
				p := DefaultPrimaryProfile()
				p.MaxSteps = 7
				queue := &pageControlledRuns{&controlledRuns{RunStore: db}, db}
				h, err := New(Config{Store: db, Durable: queue, Artifacts: files, Agents: agents, Primary: p, RuntimeID: id,
					Quota: meter, QuotaLimits: quota.Limits{MaxRunToolCalls: tools, MaxRunSteps: 7},
					SpeculationAllowed: func() bool { return true },
					Chat:               func(context.Context, providers.Role) (providers.ChatProvider, error) { return model, nil }})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(h.Close)
				return h
			}
			active := worker("one")
			if _, err := active.SubmitRun(ctx, owner, sess.ID, "progress", TurnInput{Text: "Read to the end of " + ref.URI}); err != nil {
				t.Fatal(err)
			}
			r := claimStepTest(t, db, "one")
			moved := false
			for step := 0; step < 36 && r.Status == store.RunRunning; step++ {
				r, err = active.ExecuteRunStep(ctx, r)
				if err != nil {
					t.Fatal(err)
				}
				if !moved && r.Status == store.RunRunning && r.SubtreeUsage.ToolCalls == 3 && files.delivered.Load() == 3 {
					if err := db.ReleaseRunLease(ctx, r); err != nil {
						t.Fatal(err)
					}
					active = worker("two")
					r = claimStepTest(t, db, "two")
					moved = true
				}
				if r.Status != store.RunWaitingApproval {
					continue
				}
				waits++
				if r.Interaction == nil || r.Interaction.ToolName != "read_artifact" || r.Interaction.RiskReason != "repeated_artifact_page" || r.LeaseOwner != "" {
					t.Fatalf("unexpected interaction %+v", r.Interaction)
				}
				if int(r.SubtreeUsage.ToolCalls) != calls-1 || int(files.attempts.Load()) != calls-1 {
					t.Fatal("a held read was executed or charged")
				}
				d := interactiveDecision(r, store.Reject)
				if _, err := db.DecideInteraction(ctx, other, r.ID, d); !errors.Is(err, store.ErrNotFound) {
					t.Fatalf("decision from another owner: %v", err)
				}
				switch trial {
				case "edit", "limited", "foreign":
					d.Decision = store.ModifyAndApprove
					d.ModifiedArgs = json.RawMessage(makeArgs(ref.URI, -1))
					if _, err := db.DecideInteraction(ctx, owner, r.ID, d); !errors.Is(err, api.ErrInvalid) {
						t.Fatalf("invalid edit: %v", err)
					}
					d.ModifiedArgs = json.RawMessage(makeArgs(ref.URI, 4))
					if trial == "foreign" {
						d.ModifiedArgs = json.RawMessage(makeArgs(secret.URI, 0))
					}
				case "approve":
					if waits == 1 {
						d.Decision = store.Approve
					}
				case "revoked":
					v.ToolPolicy.AlwaysLoadedTools = nil
					if _, err := agents.Publish(ctx, owner, "reader", v, 1); err != nil {
						t.Fatal(err)
					}
					d.Decision = store.Approve
				}
				if _, err := db.DecideInteraction(ctx, owner, r.ID, d); err != nil {
					t.Fatal(err)
				}
				active = worker(fmt.Sprintf("resume%d", waits))
				r = claimStepTest(t, db, fmt.Sprintf("resume%d", waits))
			}
			t.Logf("status=%s error=%q calls=%d reads=%d delivered=%d charges=%d hints=%d approvals=%d", r.Status, r.LastError, calls, files.attempts.Load(), files.delivered.Load(), r.SubtreeUsage.ToolCalls, hints, waits)
			if !moved || hints != 1 {
				t.Fatal("expected one hint after takeover")
			}
			wantReads, wantWaits := 4, 1
			wantCalls := 5
			wantStatus := store.RunCompleted
			switch trial {
			case "navigate":
				wantWaits = 0
			case "reject":
				wantReads = 3
			case "approve":
				wantWaits = 2
				wantCalls = 6
			case "limited":
				wantReads = 3
				wantStatus = store.RunFailed
			case "foreign":
				wantStatus = store.RunFailed
				if files.delivered.Load() != 3 || !files.missing.Load() {
					t.Fatal("foreign page was delivered")
				}
			case "revoked":
				wantReads = 3
				wantStatus = store.RunFailed
			}
			if wantStatus == store.RunFailed {
				wantCalls = 4
			}
			if calls != wantCalls || waits != wantWaits || int(files.attempts.Load()) != wantReads || int(r.SubtreeUsage.ToolCalls) != wantReads || r.Status != wantStatus {
				t.Fatal("unexpected dispatch/approval/usage")
			}
			if trial == "limited" && r.LastError != "quota_exceeded" {
				t.Fatal("tool cap was not enforced")
			}
			if trial == "revoked" && r.LastError != "authorization denied" {
				t.Fatal("revoked grant was not checked")
			}
		})
	}
}
