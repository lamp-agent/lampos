package store_test

import (
	"context"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

type fixedCompletion struct {
	providers.ChatProvider
	result providers.ChatResult
}

func (m fixedCompletion) Complete(context.Context, providers.ChatRequest) (providers.ChatResult, error) {
	return m.result, nil
}

func TestIncompleteCompactionPreservesRecall(t *testing.T) {
	ctx := context.Background()
	repo := store.NewMemory()
	s := session(t, repo)
	appendMsg(t, repo, s, "one", "first turn", api.User, 0)
	appendMsg(t, repo, s, "two", "second turn", api.User, 1)
	policy := store.DefaultPolicy()
	policy.PrimaryTurns = 1
	if err := store.Compact(ctx, repo, s, policy, &summarizer{}); err != nil {
		t.Fatal(err)
	}
	appendMsg(t, repo, s, "three", "third turn", api.User, 3)
	for _, reason := range []string{"length", "content_filter", "tool_calls", ""} {
		t.Run("finish_"+reason, func(t *testing.T) {
			result := providers.ChatResult{FinishReason: reason, Message: providers.Message{
				Role: api.Assistant, Parts: []providers.Part{{Text: "partial summary"}},
			}}
			if err := store.Compact(ctx, repo, s, policy, fixedCompletion{result: result}); err == nil {
				t.Fatal("accepted incomplete summary")
			}
			w, err := repo.Recall(ctx, s.Owner, s.ID)
			if err != nil || w.Head != 4 || w.Summary == nil || w.Summary.Seq != 3 || w.Summary.CoveredThrough != 1 ||
				len(w.Events) != 2 || w.Events[0].ID != "two" || w.Events[1].ID != "three" {
				t.Fatalf("incomplete summary changed recall: %+v, %v", w, err)
			}
		})
	}
}
func TestSteerIsCompactedWithItsOriginatingTurn(t *testing.T) {
	ctx := t.Context()
	repo := store.NewMemory()
	s := session(t, repo)
	appendMsg(t, repo, s, "user-1", "inspect these two files", api.User, 0)
	steer := harness.SessionEvent{ID: "steer-1", SessionID: s.ID, DotID: s.DotID, Owner: s.Owner,
		Role: api.User, Modality: api.Text, Text: "use the second one", Subtype: "STEER"}
	if _, err := repo.AppendEvent(ctx, steer, 1); err != nil {
		t.Fatal(err)
	}
	policy := store.DefaultPolicy()
	policy.PrimaryTurns = 1
	if err := store.Compact(ctx, repo, s, policy, &summarizer{}); err != nil {
		t.Fatal(err)
	}
	w, err := repo.Recall(ctx, s.Owner, s.ID)
	if err != nil || w.Summary != nil || len(w.Events) != 2 {
		t.Fatalf("steer split an active turn: %+v, %v", w, err)
	}
	appendMsg(t, repo, s, "user-2", "next turn", api.User, 2)
	if err = store.Compact(ctx, repo, s, policy, &summarizer{}); err != nil {
		t.Fatal(err)
	}
	w, err = repo.Recall(ctx, s.Owner, s.ID)
	if err != nil || w.Summary == nil || w.Summary.CoveredThrough != 2 || len(w.Events) != 1 || w.Events[0].ID != "user-2" {
		t.Fatalf("incomplete turn coverage: %+v, %v", w, err)
	}
}
