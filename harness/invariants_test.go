package harness

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
)

func TestTaskLineageRequiresBothReferences(t *testing.T) {
	for _, tc := range []struct {
		parent, origin string
		valid          bool
	}{
		{"", "", true},
		{"primary", "event", true},
		{"primary", "", false},
		{"", "event", false},
		{"task", "event", false},
	} {
		session := Session{
			Owner:              api.Scope{TenantID: "acme", UserID: "ada"},
			DotID:              "dot",
			ID:                 "task",
			Kind:               Task,
			AgentID:            "researcher",
			AgentVersion:       2,
			ParentSessionID:    tc.parent,
			SpawnedFromEventID: tc.origin,
		}
		err := session.Validate()
		if (err == nil) != tc.valid || (err != nil && !errors.Is(err, api.ErrInvalid)) {
			t.Errorf("parent=%q origin=%q: unexpected error %v", tc.parent, tc.origin, err)
		}
	}
}

func TestSessionRequiresExplicitAgentVersion(t *testing.T) {
	s := Session{ID: "task", DotID: "dot", Owner: api.Scope{TenantID: "acme", UserID: "ada"}, Kind: Task}
	for _, ref := range []struct {
		id      string
		version int
	}{{"", 0}, {"", 1}, {DefaultAgentID, 0}} {
		s.AgentID, s.AgentVersion = ref.id, ref.version
		if !errors.Is(s.Validate(), api.ErrInvalid) {
			t.Fatalf("accepted missing agent identity %q@%d", ref.id, ref.version)
		}
	}
}

// This cache retains an immutable window and deliberately returns it by value.
type borrowedWindow struct{ window Window }

func (c borrowedWindow) Lookup(context.Context, WindowKey) (Window, bool, error) {
	return c.window, true, nil
}

func (borrowedWindow) PublishIfNewer(context.Context, WindowKey, Window, time.Duration) error {
	panic("unexpected cache write on hit")
}

type unexpectedColdRead struct{}

func (unexpectedColdRead) Read(context.Context, WindowKey) (Window, error) {
	panic("unexpected SQL recall on cache hit")
}

func TestWarmRecallReturnsCallerOwnedData(t *testing.T) {
	cache := borrowedWindow{window: Window{
		Summary: &SessionEvent{Text: "summary"},
		Events: []SessionEvent{{
			Text:  "remember",
			Media: []api.Attachment{{URI: "s3://media/private"}},
			Tool:  []byte("{}"),
			Call:  &CallTurn{TurnID: "turn"},
		}},
	}}
	service, err := NewRecallService(cache, unexpectedColdRead{}, time.Minute, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	key := WindowKey{Owner: api.Scope{TenantID: "t", UserID: "u"}, SessionID: "s"}
	ctx := context.Background()
	got, err := service.Recall(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	got.Summary.Text = "changed"
	got.Events[0].Text = "changed"
	got.Events[0].Media[0].URI = "changed"
	got.Events[0].Tool[0] = 'x'
	got.Events[0].Call.TurnID = "changed"

	got, err = service.Recall(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	e := got.Events[0]
	if got.Summary.Text != "summary" || e.Text != "remember" || e.Media[0].URI != "s3://media/private" || string(e.Tool) != "{}" || e.Call.TurnID != "turn" {
		t.Fatalf("one reader changed another reader's window: %+v", got)
	}
}

type alwaysMiss struct{}

func (alwaysMiss) Lookup(context.Context, WindowKey) (Window, bool, error) {
	return Window{}, false, nil
}

func (alwaysMiss) PublishIfNewer(context.Context, WindowKey, Window, time.Duration) error {
	return nil
}

type scopedReads struct {
	started chan WindowKey
	release chan struct{}
}

func (db *scopedReads) Read(ctx context.Context, key WindowKey) (Window, error) {
	db.started <- key
	select {
	case <-ctx.Done():
		return Window{}, ctx.Err()
	case <-db.release:
		return Window{Events: []SessionEvent{{Owner: key.Owner, SessionID: key.SessionID}}}, nil
	}
}

func TestRecallCoalescesOnlyWithinOwner(t *testing.T) {
	db := &scopedReads{started: make(chan WindowKey, 3), release: make(chan struct{})}
	service, err := NewRecallService(alwaysMiss{}, db, time.Minute, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	owners := []api.Scope{
		{TenantID: "a", UserID: "u"},
		{TenantID: "b", UserID: "u"},
		{TenantID: "a", UserID: "v"},
	}
	type result struct {
		owner  api.Scope
		window Window
		err    error
	}
	results := make(chan result, len(owners))
	for _, owner := range owners {
		go func() {
			window, readErr := service.Recall(ctx, WindowKey{Owner: owner, SessionID: "same-id"})
			results <- result{owner, window, readErr}
		}()
	}
	// All reads must reach SQL before the first can return. A coalescer keyed
	// only by session or user would share one owner's in-flight work.
	for range owners {
		select {
		case <-db.started:
		case <-ctx.Done():
			close(db.release)
			t.Fatal("distinct owners shared an in-flight read")
		}
	}
	close(db.release)
	for range owners {
		r := <-results
		if r.err != nil || len(r.window.Events) != 1 || r.window.Events[0].Owner != r.owner {
			t.Fatalf("owner %v received %+v, %v", r.owner, r.window, r.err)
		}
	}
}
