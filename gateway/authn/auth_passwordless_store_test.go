package authn

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
)

type failingBootstrap struct {
	err error
}

func (r failingBootstrap) EnsureDot(ctx context.Context, owner api.Scope) (harness.Dot, harness.Session, error) {
	return harness.Dot{}, harness.Session{}, r.err
}

func TestMemoryBootstrapFailureLeavesTicketUsable(t *testing.T) {
	ctx := context.Background()
	auth := NewMemory()
	owner := api.Scope{TenantID: "org", UserID: "alice"}
	q := Change{Action: "login", Owner: owner, TicketDigest: CredentialDigest("a"), NextDigest: CredentialDigest("b")}
	unavailable := errors.New("storage unavailable")
	if _, err := auth.change(ctx, q, time.Now(), failingBootstrap{err: unavailable}); !errors.Is(err, unavailable) {
		t.Fatal(err)
	}
	if len(auth.spent) != 0 || len(auth.grants) != 0 {
		t.Fatal("failed provisioning changed credentials")
	}
	if got, err := auth.change(ctx, q, time.Now(), store.NewMemory()); err != nil || got != owner {
		t.Fatal(got, err)
	}
}
