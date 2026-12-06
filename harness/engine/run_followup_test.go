package engine

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

func TestDelegatedFollowupRefreshesOnlyNewRun(t *testing.T) {
	t.Run("memory", func(t *testing.T) {
		db := store.NewMemory()
		testDelegatedFollowup(t, db, db)
	})
	t.Run("postgres", func(t *testing.T) {
		a, b := codePostgresPools(t)
		testDelegatedFollowup(t, store.NewPostgres(a), store.NewPostgres(b))
	})
}

type followupRepo interface {
	Store
	store.RunStore
}

func testDelegatedFollowup(t *testing.T, db, peer followupRepo) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	replica := func(repo followupRepo) *DynamicHarness {
		t.Helper()
		h, err := NewProfileFixture(Config{Store: repo, Durable: &controlledRuns{RunStore: repo},
			Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) {
				return providers.Loopback{}, nil
			}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(h.Close)
		return h
	}
	a, b := replica(db), replica(peer)
	_, parent, err := db.EnsureDot(ctx, api.Scope{TenantID: "delegation", UserID: "owner"})
	if err != nil {
		t.Fatal(err)
	}
	const initialGrant = `"at-spawn"`
	a.cfg.ChildGrant = func(context.Context, harness.Session, harness.Session, HarnessProfile) (json.RawMessage, error) {
		return json.RawMessage(initialGrant), nil
	}
	origin, err := a.append(ctx, &parent, harness.SessionEvent{Role: api.User, Modality: api.Text, Text: "delegate"})
	if err != nil {
		t.Fatal(err)
	}
	child, err := a.Spawn(ctx, parent, origin, SpawnRequest{Task: "first", OperationID: "spawn", Overrides: RunOverrides{ToolNames: []string{}}})
	if err != nil {
		t.Fatal(err)
	}
	old, err := db.GetRun(ctx, parent.Owner, dispatchID("delegated-run", child.ID))
	if err != nil {
		t.Fatal(err)
	}
	grant := func(r store.Run) string {
		t.Helper()
		var input RunInput
		if err := json.Unmarshal(r.Input, &input); err != nil {
			t.Fatal(err)
		}
		return string(input.ParentGrant)
	}
	if grant(old) != initialGrant {
		t.Fatal("original delegation lost its grant")
	}

	// Both replicas must miss GetRun before either can commit. Simulate a
	// publication between their grant resolutions for the same user message.
	ready := make(chan struct{}, 2)
	start := make(chan struct{})
	refresh := func(current string) func(context.Context, harness.Session, HarnessProfile, json.RawMessage) (json.RawMessage, error) {
		return func(ctx context.Context, s harness.Session, p HarnessProfile, original json.RawMessage) (json.RawMessage, error) {
			if s.ID != child.ID || string(original) != initialGrant || len(p.ToolNames) != 0 {
				return nil, errors.New("follow-up exceeded the source grant or used the wrong session")
			}
			ready <- struct{}{}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-start:
				return json.RawMessage(current), nil
			}
		}
	}
	a.cfg.RefreshChildGrant = refresh(`"bundle-a"`)
	b.cfg.RefreshChildGrant = refresh(`"bundle-b"`)
	input := TurnInput{Text: "follow", Images: []api.Attachment{{URI: "s3://fixture/a", MIME: "image/png"}}}
	type result struct {
		run store.Run
		err error
	}
	results := make(chan result, 2)
	for _, replica := range []*DynamicHarness{a, b} {
		go func() {
			r, err := replica.SubmitRun(ctx, child.Owner, child.ID, "repeat", input)
			results <- result{r, err}
		}()
	}
	for range 2 {
		select {
		case <-ready:
		case early := <-results:
			t.Fatalf("submission did not reach refresh: %v", early.err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	close(start)
	first, second := <-results, <-results
	if first.err != nil || second.err != nil || first.run.ID != second.run.ID ||
		!slices.Contains([]string{`"bundle-a"`, `"bundle-b"`}, grant(first.run)) || grant(first.run) != grant(second.run) {
		t.Fatal("concurrent submissions produced different grants", first, second)
	}
	b.cfg.RefreshChildGrant = func(context.Context, harness.Session, HarnessProfile, json.RawMessage) (json.RawMessage, error) {
		return nil, api.ErrUnauthorizedForAgent
	}
	retry, err := b.SubmitRun(ctx, child.Owner, child.ID, "repeat", input)
	if err != nil || retry.ID != first.run.ID || grant(retry) != grant(first.run) {
		t.Fatal("replay changed the submitted authorization", err)
	}
	for _, changed := range []TurnInput{
		{Text: "different text", Images: input.Images},
		{Text: input.Text},
		{Text: input.Text, Images: input.Images, Overrides: RunOverrides{ToolNames: []string{}}},
	} {
		if _, err := b.SubmitRun(ctx, child.Owner, child.ID, "repeat", changed); !errors.Is(err, api.ErrConflict) {
			t.Fatalf("operation ID admitted different input: %v", err)
		}
	}
	if _, err := b.SubmitRun(ctx, child.Owner, child.ID, "independent", input); !errors.Is(err, api.ErrUnauthorizedForAgent) {
		t.Fatalf("new submission reused the old authorization: %v", err)
	}
	a.cfg.RefreshChildGrant = refresh(`"published"`)
	next, err := a.SubmitRun(ctx, child.Owner, child.ID, "independent", input)
	if err != nil || next.ID == first.run.ID || grant(next) != `"published"` {
		t.Fatal("new run did not capture the published grant", err)
	}
	runs, err := db.ListRuns(ctx, child.Owner, child.ID, 10)
	if err != nil || len(runs) != 3 {
		t.Fatalf("expected one initial run and two follow-ups, got %d: %v", len(runs), err)
	}
}
