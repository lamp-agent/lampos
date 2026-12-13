package engine

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

// Stop after an external effect and its receipt have committed. The successor
// gets a fresh model adapter and tool registry. Only PostgreSQL can tell it
// which tool is done and how to continue the native provider conversation.
func TestPostgresPrivateContinuationAcrossWorkerTakeover(t *testing.T) {
	for _, scenario := range []string{"resume", "revoked key", "no key"} {
		t.Run(scenario, func(t *testing.T) {
			poolA, poolB := codePostgresPools(t)
			a, b := store.NewPostgres(poolA), store.NewPostgres(poolB)
			ctx := t.Context()
			owner := api.Scope{TenantID: "continuation", UserID: "owner"}
			_, session, err := a.EnsureDot(ctx, owner)
			if err != nil {
				t.Fatal(err)
			}
			var calls atomic.Int32
			model := continuationModelFixture(t, scenario, &calls)
			worker := func(id string, db *store.Postgres, key ContinuationCipher, effects *fixtures) *DynamicHarness {
				t.Helper()
				profile := DefaultPrimaryProfile()
				profile.ToolNames = []string{"inspect"}
				client := model()
				h, err := NewProfileFixture(Config{
					Store: db, Durable: &controlledRuns{RunStore: db}, Memory: db,
					RuntimeID: id, Primary: profile, Tools: effects, Continuations: key,
					Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return client, nil },
				})
				if err != nil {
					t.Fatal(err)
				}
				return h
			}
			firstEffects, nextEffects := &fixtures{}, &fixtures{}
			first := worker("first", a, testReplayKey(t, 1), firstEffects)
			stop := sync.OnceFunc(first.Close)
			t.Cleanup(stop)
			run, err := first.SubmitRun(ctx, owner, session.ID, "native", TurnInput{Text: "inspect"})
			if err != nil {
				t.Fatal(err)
			}
			// The provider deliberately reuses call_123. Verify step-specific
			// operation identities, so a repeated effect cannot mask a lost one.
			id := run.ID
			effect := func(step int) func(context.Context, providers.ToolCall) (json.RawMessage, error) {
				return func(ctx context.Context, call providers.ToolCall) (json.RawMessage, error) {
					if call.ID != "call_123" || api.ToolIdempotencyKeyFromContext(ctx) != api.ToolIdempotencyKey(id, step, call.ID) {
						t.Errorf("wrong dispatch identity on worker for step %d", step)
					}
					return json.Marshal(map[string]int{"committed_step": step})
				}
			}
			firstEffects.invoke, nextEffects.invoke = effect(1), effect(2)
			run = claimStepTest(t, a, "first")
			for range 2 {
				run, err = first.ExecuteRunStep(ctx, run)
				if err != nil {
					t.Fatal(err)
				}
			}
			checkContinuationScope(t, first, session, run)
			old, err := first.ExecuteRunStep(ctx, run)
			if err != nil || old.Status != store.RunRunning || calls.Load() != 1 || firstEffects.ops.Load() != 1 {
				t.Fatalf("first committed tool: %s, model=%d effects=%d err=%v", old.Status, calls.Load(), firstEffects.ops.Load(), err)
			}
			stop()
			if err = poolA.Close(); err != nil {
				t.Fatal(err)
			}

			saved, err := b.GetRun(ctx, owner, id)
			if err != nil {
				t.Fatal(err)
			}
			var checkpoint runCheckpoint
			var chain []sealedContinuation
			if checkpoint.decode(saved.Checkpoint, id) != nil || checkpoint.ModelStep != 2 || len(checkpoint.Calls) != 0 ||
				json.Unmarshal(checkpoint.OpaqueReasoning, &chain) != nil || len(chain) != 1 || chain[0].Epoch != old.LeaseEpoch ||
				chain[0].ModelStep != 1 || len(chain[0].Body) == 0 || bytes.Contains(chain[0].Body, []byte("private-receipt-")) ||
				bytes.Contains(saved.Checkpoint, []byte("private-receipt-")) {
				t.Fatal("missing encrypted first turn or invalid tool checkpoint in PostgreSQL")
			}
			assertPostgresContinuationPrivate(t, b, saved, chain[0], 1)
			if pending, err := b.ClaimRun(ctx, "next", time.Minute); err != nil || pending != nil {
				t.Fatalf("successor claimed before expiry: %v", err)
			}
			result, err := poolB.ExecContext(ctx, `UPDATE agent_runs SET lease_expires_at=to_timestamp(0)
				WHERE id=$1 AND lease_owner=$2 AND lease_epoch=$3 AND status='RUNNING'`, id, old.LeaseOwner, old.LeaseEpoch)
			if err != nil {
				t.Fatal(err)
			}
			if n, err := result.RowsAffected(); err != nil || n != 1 {
				t.Fatalf("expire first lease: rows=%d err=%v", n, err)
			}
			run = claimStepTest(t, b, "next")
			if run.ID != id || run.LeaseEpoch != old.LeaseEpoch+1 || run.CrashTakeoverCount != 1 || !bytes.Equal(run.Checkpoint, saved.Checkpoint) {
				t.Fatal("takeover did not preserve the committed checkpoint")
			}
			if _, err := b.CommitRunStep(ctx, old, store.RunStep{Status: store.RunCompleted}); !errors.Is(err, store.ErrStaleLeaseFence) {
				t.Fatalf("stale worker could replace the checkpoint: %v", err)
			}
			var key ContinuationCipher
			switch scenario {
			case "resume":
				key = testReplayKey(t, 1)
			case "revoked key":
				key = testReplayKey(t, 2)
			}
			next := worker("next", b, key, nextEffects)
			defer next.Close()
			for i := 0; i < 8 && run.Status == store.RunRunning; i++ {
				run, err = next.ExecuteRunStep(ctx, run)
				if err != nil {
					t.Fatal(err)
				}
			}
			if run.Status != store.RunCompleted || calls.Load() != 3 || firstEffects.ops.Load() != 1 || nextEffects.ops.Load() != 1 {
				t.Fatalf("status=%s, model=%d, effects=%d/%d", run.Status, calls.Load(), firstEffects.ops.Load(), nextEffects.ops.Load())
			}
			done, err := b.GetRun(ctx, owner, id)
			if err != nil || done.Status != store.RunCompleted {
				t.Fatalf("terminal row unavailable: %v", err)
			}
			assertPostgresContinuationPrivate(t, b, done, chain[0], 2)
		})
	}
}

func assertPostgresContinuationPrivate(t *testing.T, db *store.Postgres, run store.Run, entry sealedContinuation, want int) {
	t.Helper()
	events, err := db.History(t.Context(), run.Owner, run.SessionID, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	stream, err := db.ListRunEvents(t.Context(), run.Owner, run.SessionID, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	var receipts, results int
	for _, ev := range events {
		if ev.Role == api.Tool {
			receipts++
		}
	}
	for _, ev := range stream {
		if ev.Type == "tool.result" {
			results++
			var receipt struct {
				Step   int `json:"step"`
				Result struct {
					Committed int `json:"committed_step"`
				} `json:"result"`
			}
			if json.Unmarshal(ev.Data, &receipt) != nil || receipt.Step != results || receipt.Result.Committed != results {
				t.Fatalf("receipt %d does not match the committed model step", results)
			}
		}
	}
	if receipts != want || results != want {
		t.Fatalf("wanted %d tools, history=%d, journal=%d", want, receipts, results)
	}
	public, err := json.Marshal([]any{events, stream, run})
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{"opaque_reasoning", "private-receipt-", "encrypted_content", base64.StdEncoding.EncodeToString(entry.Body)} {
		if bytes.Contains(public, []byte(secret)) {
			t.Fatal("provider-private receipt or ciphertext in public projection")
		}
		if run.Status == store.RunCompleted && bytes.Contains(run.Checkpoint, []byte(secret)) {
			t.Fatal("terminal checkpoint retained private state")
		}
	}
}
