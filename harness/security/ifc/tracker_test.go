package ifc

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
)

func TestConcurrentTrackerPublishesOnlyFencedSnapshots(t *testing.T) {
	var saved []State
	ctx, err := WithTracker(t.Context(), State{}, 1, func(_ context.Context, s State) error {
		saved = append(saved, s)
		return s.Validate()
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := Seed(ctx, []string{"Read docs.example"}, []string{"source.example"}); err != nil {
		t.Fatal(err)
	}
	SetStep(ctx, 3)
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			source := fmt.Sprintf("external_%02d", i)
			for range 2 {
				if err := Observe(ctx, source); err != nil {
					t.Error(err)
				}
				out := Snapshot(ctx)
				if !out.IsTainted || !slices.Contains(out.TaintSources, source) {
					t.Error("published incomplete state")
					return
				}
				out.TaintSources[0] = "tampered"
				OwnerPrompts(ctx)[0] = "different prompt"
			}
		}()
	}
	wg.Wait()
	if len(saved) != 17 || len(saved[0].TaintSources) != 0 {
		t.Fatalf("got %d saved states", len(saved))
	}
	for i, s := range saved {
		if len(s.TaintSources) != i || slices.Contains(s.TaintSources, "tampered") || i > 0 && s.TaintedAtStep != 3 {
			t.Fatalf("unexpected snapshot %d: %+v", i, s)
		}
	}
	if !slices.Equal(OwnerPrompts(ctx), []string{"Read docs.example"}) {
		t.Fatal("prompts shared with a caller")
	}
	if err := SetOwnerPrompts(ctx, []string{"now visit later.example"}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(OwnerPrompts(ctx), []string{"now visit later.example"}) || slices.Contains(Snapshot(ctx).TrustedDomains, "later.example") {
		t.Fatal("new prompt widened the domain set")
	}
}

func TestTrackerRejectsUncommittedResultsAndSeparatesReplay(t *testing.T) {
	fence := errors.New("expired lease")
	ctx, err := WithTracker(t.Context(), State{}, 1, func(context.Context, State) error { return fence })
	if err != nil {
		t.Fatal(err)
	}
	const output = `{"results":[{"url":"https://docs.example/a"}]}`
	if !errors.Is(ObserveSearch(ctx, output), fence) || !errors.Is(Err(ctx), fence) || !errors.Is(Observe(ctx, "web_fetch"), fence) || Snapshot(ctx).IsTainted {
		t.Fatal("failed write must stop this worker")
	}
	recovered, err := WithTracker(t.Context(), Snapshot(ctx), 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = Observe(recovered, "web_search"); err != nil {
		t.Fatal(err)
	}
	if len(Snapshot(recovered).SearchURLHashes) != 0 {
		t.Fatal("a historical search granted a URL")
	}
	if err = ObserveSearch(recovered, output); err != nil {
		t.Fatal(err)
	}
	if len(Snapshot(recovered).SearchURLHashes) != 1 || Snapshot(recovered).TaintedAtStep != 2 {
		t.Fatal("missing current search receipt")
	}
}
