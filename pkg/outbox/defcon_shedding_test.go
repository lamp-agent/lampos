package outbox

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	wire "github.com/lamp-agent/lampos/api/outbox"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

// The controller trips after destination resolution but before the POST. The
// stored lease stays fenced, even with a retry budget of exactly one.
func TestDefconParksClaimAndDeliversOnceAfterRecovery(t *testing.T) {
	ctx := t.Context()
	ctl, err := defcon.New(defcon.Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	restore, err := defcon.Install(ctl)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(restore)
	spy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Lamp-Event-ID") == "" {
			t.Error("missing event ID")
		}
		w.WriteHeader(204)
	}))
	defer spy.Close()
	var hits atomic.Int32
	wrapper := *spy.Client()
	wrapper.Transport = countDelivery{next: spy.Client().Transport, n: &hits}
	for _, backend := range []string{"memory", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			var queue Store
			if backend == "memory" {
				q := &Memory{}
				q.Enqueue(spy.URL, wire.Event{ID: "event", AppID: "portal", Payload: []byte(`{}`)})
				queue = q
			} else {
				t.Setenv("LAMP_ENVELOPE_KEYS", `{"active":"fixture","keys":{"fixture":"AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8="}}`)
				db := pushDatabase(t)
				sealed, err := (Postgres{}).SealWebhook(ctx, "portal", spy.URL, []byte("fixture-secret-key-for-a-callback"))
				if err != nil {
					t.Fatal(err)
				}
				if _, err := db.ExecContext(ctx, `INSERT INTO tenant_apps(id,name,api_key_hash,allowed_agent_ids,status,webhook_url,webhook_signing_secret) VALUES ('portal','Portal',sha256('fixture'),'["dot-default"]','ACTIVE',$1,$2)`, spy.URL, sealed); err != nil {
					t.Fatal(err)
				}
				task := ownedPushTask(t, db, "portal", "owner")
				if _, err := db.ExecContext(ctx, "UPDATE agent_runs SET status='COMPLETED' WHERE id=$1", task.RunID); err != nil {
					t.Fatal(err)
				}
				queue = Postgres{DB: db}
			}
			oldHits := hits.Load()
			trip := true
			d, err := New(queue, func(context.Context, string) (string, []byte, bool, error) {
				if trip {
					trip = false
					if err := ctl.Override(ctx, defcon.SafeReadonly); err != nil {
						t.Fatal(err)
					}
				}
				return spy.URL, []byte("key"), true, nil
			}, &wrapper, Config{MaxAttempts: 1}, nil)
			if err != nil {
				t.Fatal(err)
			}
			claimed, err := queue.Claim(ctx, 1, time.Minute, 1)
			if err != nil || len(claimed) != 1 {
				t.Fatal(claimed, err)
			}
			if err = d.dispatch(ctx, claimed[0]); err != nil {
				t.Fatal(err)
			}
			if n, err := d.Once(ctx); n != 0 || err != nil || hits.Load() != oldHits {
				t.Fatal("maintenance sent callback", n, hits.Load(), err)
			}
			if err = ctl.Override(ctx, defcon.Normal); err != nil {
				t.Fatal(err)
			}
			retried, err := queue.Claim(ctx, 1, time.Minute, 1)
			if err != nil || len(retried) != 1 || retried[0].Attempt != 2 {
				t.Fatal(retried, err)
			}
			if err = queue.Finish(ctx, claimed[0], Outcome{State: Delivered}); err != ErrStaleClaim {
				t.Fatal("old attempt still valid", err)
			}
			if err = d.dispatch(ctx, retried[0]); err != nil || hits.Load() != oldHits+1 {
				t.Fatal("recovery failed", err, hits.Load())
			}
		})
	}
}

type countDelivery struct {
	next http.RoundTripper
	n    *atomic.Int32
}

func (c countDelivery) RoundTrip(r *http.Request) (*http.Response, error) {
	c.n.Add(1)
	return c.next.RoundTrip(r)
}
