package artifacts

import (
	"context"
	"sync"
	"testing"

	"github.com/lamp-agent/lampos/api"
)

func TestToolWritesBoundToOneOperation(t *testing.T) {
	repo, other := NewMemory(), NewMemory()
	owner := api.Scope{TenantID: "trial", UserID: "one"}
	alternate := api.Scope{TenantID: "trial", UserID: "two"}
	observe := func(op string) context.Context {
		return repo.TrackToolWrites(api.WithToolIdempotencyKey(t.Context(), op), owner, "session")
	}
	first, second := observe("first"), observe("second")
	put := func(r *Repository, ctx context.Context, o api.Scope, session string) string {
		ref, err := r.Put(ctx, o, session, "text/plain", []byte("identical content"))
		if err != nil {
			t.Fatal(err)
		}
		return ref.ID
	}
	id := put(repo, t.Context(), owner, "session")
	put(other, first, owner, "session")
	put(repo, first, alternate, "session")
	put(repo, first, owner, "another")
	put(repo, api.WithToolIdempotencyKey(first, "nested"), owner, "session")
	if _, err := repo.Put(WithRegistrationFence(first, func() error { return api.ErrConflict }), owner, "session", "text/plain", []byte("identical content")); err == nil {
		t.Fatal("failed registration expected")
	}
	if repo.ToolWrote(first, owner, "session", id) {
		t.Fatal("other or failed registration credited")
	}
	if got := put(repo, first, owner, "session"); got != id || !repo.ToolWrote(first, owner, "session", id) {
		t.Fatal("missing successful registration")
	}
	if other.ToolWrote(first, owner, "session", id) || repo.ToolWrote(first, alternate, "session", id) || repo.ToolWrote(first, owner, "another", id) || repo.ToolWrote(second, owner, "session", id) || repo.ToolWrote(api.WithToolIdempotencyKey(first, "nested"), owner, "session", id) {
		t.Fatal("receipt leaked outside invocation")
	}
}

func TestConcurrentToolWriteObservation(t *testing.T) {
	repo := NewMemory()
	owner := api.Scope{TenantID: "trial", UserID: "writer"}
	ctx := repo.TrackToolWrites(api.WithToolIdempotencyKey(t.Context(), "publish"), owner, "s")
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ref, err := repo.Put(ctx, owner, "s", "text/plain", []byte{byte(i)})
			if err != nil || !repo.ToolWrote(ctx, owner, "s", ref.ID) {
				t.Error("lost write", err)
			}
		}()
	}
	wg.Wait()
}
