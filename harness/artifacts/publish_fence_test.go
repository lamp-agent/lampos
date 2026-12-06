package artifacts

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
)

type changingCatalog struct {
	*testCatalog
	lookups int
	revoke  bool
}

func (c *changingCatalog) Get(ctx context.Context, o api.Scope, id string) (harness.Session, error) {
	c.lookups++
	if c.revoke && c.lookups > 1 {
		return harness.Session{}, api.ErrForbidden
	}
	return c.testCatalog.Get(ctx, o, id)
}

type observedBlobWrites struct {
	*memory
	writes int
}

func (b *observedBlobWrites) observe(ctx context.Context) error {
	until, ok := ctx.Deadline()
	if !ok || time.Until(until) <= 0 || time.Until(until) > 4*time.Minute {
		return errors.New("upload missing publication deadline")
	}
	b.writes++
	return nil
}

func (b *observedBlobWrites) Put(ctx context.Context, key, mime string, data []byte) error {
	if err := b.observe(ctx); err != nil {
		return err
	}
	return b.memory.Put(ctx, key, mime, data)
}

func (b *observedBlobWrites) PutStream(ctx context.Context, key, mime string, src io.Reader, n int64, digest string) error {
	if err := b.observe(ctx); err != nil {
		return err
	}
	return b.memory.PutStream(ctx, key, mime, src, n, digest)
}

func TestArtifactPublicationRechecksOwnerAndLeaseBeforeUploading(t *testing.T) {
	o := api.Scope{TenantID: "tenant", UserID: "owner"}
	for name, publish := range map[string]func(context.Context, *Repository) (Reference, error){
		"ordinary": func(ctx context.Context, r *Repository) (Reference, error) {
			return r.Put(ctx, o, "s", "text/plain", []byte("x"))
		},
		"call": func(ctx context.Context, r *Repository) (Reference, error) {
			return r.PutCall(ctx, CallScope{Owner: o, SessionID: "s", CallID: "call", TurnID: "turn", Role: api.User}, "audio/wav", []byte("x"))
		},
		"stream": func(ctx context.Context, r *Repository) (Reference, error) {
			return r.PutReader(ctx, o, "s", "text/plain", strings.NewReader("x"), 10)
		},
	} {
		t.Run(name, func(t *testing.T) {
			m := &memory{objects: map[string][]byte{}, refs: map[scopedID]Record{}}
			blobs := &observedBlobWrites{memory: m}
			catalog := &changingCatalog{testCatalog: &testCatalog{memory: m, owner: o}, revoke: true}
			repo, err := NewPersistent(blobs, catalog)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := publish(t.Context(), repo); !errors.Is(err, api.ErrForbidden) || blobs.writes != 0 {
				t.Fatal("revoked session uploaded bytes", err)
			}
			catalog.revoke = false
			stale := WithRegistrationFence(t.Context(), func() error { return api.ErrConflict })
			if _, err := publish(stale, repo); !errors.Is(err, api.ErrConflict) || blobs.writes != 0 {
				t.Fatal("stale lease uploaded bytes", err)
			}
			late := WithRegistrationFence(t.Context(), func() error {
				if blobs.writes != 0 {
					return api.ErrConflict
				}
				return nil
			})
			if _, err := publish(late, repo); !errors.Is(err, api.ErrConflict) || blobs.writes != 1 || len(m.refs) != 0 {
				t.Fatal("lost publication lease created a receipt", err)
			}
			if _, err := publish(t.Context(), repo); err != nil || len(m.refs) != 1 {
				t.Fatal("authorized retry failed", err)
			}
		})
	}
}
