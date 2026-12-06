package speculative

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

func fileRequest() Request {
	return Request{
		Owner: api.Scope{TenantID: "tenant", UserID: "owner"}, SessionID: "session",
		AgentID: "agent", Profile: "profile", Snapshot: "snapshot", RunID: "run", Step: 1,
		Name: "file_read", Arguments: `{"path":"config.yaml"}`, Effect: api.ReadOnly,
		Generation: func(context.Context) (uint64, bool, error) { return 1, true, nil },
	}
}

func readV1(context.Context) (json.RawMessage, error) { return json.RawMessage(`"v1"`), nil }

func await(t *testing.T, signal <-chan struct{}) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for worker")
	}
}

func TestInFlightAttachReportsOverlappedLatency(t *testing.T) {
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "")
	ctx := t.Context()
	provider, err := telemetry.Init(ctx, "speculative-test", telemetry.Config{Exporter: "memory"})
	if err != nil {
		t.Fatal(err)
	}
	defer provider.Shutdown(context.Background())

	r := fileRequest()
	r.Name = "web_search"
	r.Arguments = `{"query":"golang 1.24 release","options":{"lang":"en","limit":5}}`
	e := New(nil)
	started := make(chan struct{})
	var calls atomic.Int32
	slow := func(ctx context.Context) (json.RawMessage, error) {
		if !IsPrefetch(ctx) {
			t.Error("missing reservation marker")
		}
		if calls.Add(1) == 1 {
			close(started)
		}
		time.Sleep(150 * time.Millisecond)
		return json.RawMessage(`{"results":[]}`), nil
	}
	p := e.Prefetch(ctx, r, slow)
	await(t, started)
	time.Sleep(80 * time.Millisecond)
	r.Arguments = ` { "options":{"limit":5, "lang":"en"},"query":"golang 1.24 release"} `
	if duplicate := e.Prefetch(ctx, r, slow); duplicate != p {
		t.Fatal("lost singleflight")
	}
	joined := time.Now()
	data, ok := e.Join(ctx, r)
	waited := time.Since(joined)
	if !ok || string(data) != `{"results":[]}` || calls.Load() != 1 || IsPrefetch(ctx) {
		t.Fatalf("hit=%v calls=%d", ok, calls.Load())
	}
	// Compare measured overlap with the actual handler duration. A heavily
	// loaded machine can stretch either timer beyond the nominal 150/80ms.
	elapsed := p.finish.Sub(p.start)
	if elapsed-waited < 50*time.Millisecond {
		t.Fatalf("waited %s for a %s read", waited, elapsed)
	}
	w := httptest.NewRecorder()
	telemetry.MetricsHandler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	var saved float64
	for _, line := range strings.Split(w.Body.String(), "\n") {
		if strings.HasPrefix(line, "lamp_speculative_saved_latency_ms_sum") {
			fields := strings.Fields(line)
			saved, err = strconv.ParseFloat(fields[len(fields)-1], 64)
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	if saved < 65 || !strings.Contains(w.Body.String(), "lamp_speculative_tool_Hits_total{") {
		t.Fatalf("missing measured latency or hit: %.1f ms", saved)
	}
	t.Logf("handler %s, waited %s, saved %.1f ms", elapsed, waited, saved)
}

func TestGenerationFencesDuringReadAndAfterCompletion(t *testing.T) {
	for _, inFlight := range []bool{true, false} {
		t.Run(strconv.FormatBool(inFlight), func(t *testing.T) {
			ctx := t.Context()
			var gen atomic.Uint64
			var mutating atomic.Bool
			r := fileRequest()
			r.Generation = func(context.Context) (uint64, bool, error) { return gen.Load(), !mutating.Load(), nil }
			e := New(nil)
			release := make(chan struct{})
			p := e.Prefetch(ctx, r, func(ctx context.Context) (json.RawMessage, error) {
				<-release
				return readV1(ctx)
			})
			await(t, p.ready)
			if !inFlight {
				close(release)
				await(t, p.done)
			}
			mutating.Store(true)
			gen.Add(1)
			if inFlight {
				close(release)
			}
			if _, ok := e.Join(ctx, r); ok {
				t.Fatal("stale value during mutation")
			}
			mutating.Store(false)
			if _, ok := e.Join(ctx, r); ok {
				t.Fatal("stale value after mutation")
			}
			fresh := e.Prefetch(ctx, r, func(context.Context) (json.RawMessage, error) { return json.RawMessage(`"v2"`), nil })
			if fresh == nil || fresh == p {
				t.Fatal("old generation still reserved")
			}
			if got, ok := e.Join(ctx, r); !ok || string(got) != `"v2"` {
				t.Fatalf("fresh=%s, ok=%v", got, ok)
			}
		})
	}
}

func TestAuthorizationAndIFC(t *testing.T) {
	ctx, err := ifc.WithTracker(t.Context(), ifc.State{}, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	e := New(nil)
	r := fileRequest()
	var calls atomic.Int32
	read := func(ctx context.Context) (json.RawMessage, error) { calls.Add(1); return readV1(ctx) }
	for _, effect := range []api.SideEffectClass{"", api.Idempotent, api.ExternalMutation, "read_only"} {
		r.Effect = effect
		if e.Prefetch(ctx, r, read) != nil {
			t.Fatalf("admitted %q", effect)
		}
	}
	r.Effect = api.ReadOnly
	r.Name = "web_fetch"
	r.Arguments = `{"url":"https://other.example/resource"}`
	if e.Prefetch(ctx, r, read) != nil {
		t.Fatal("clean fetch to unapproved target")
	}
	if err := ifc.Seed(ctx, nil, []string{"allowed.example"}); err != nil {
		t.Fatal(err)
	}
	if err := ifc.Observe(ctx, "file_read"); err != nil {
		t.Fatal(err)
	}
	if e.Prefetch(ctx, r, read) != nil {
		t.Fatal("tainted untrusted fetch")
	}
	remote := r
	remote.Name = "remote_reader"
	remote.RemoteHTTP = true
	remote.Arguments = `{"destinations":[{"url":"https://other.example/data"}]}`
	if e.Prefetch(ctx, remote, read) != nil {
		t.Fatal("tainted dynamic HTTP")
	}
	r.Arguments = `{"url":"https://allowed.example/resource"}`
	if e.Prefetch(ctx, r, read) == nil {
		t.Fatal("denied trusted target")
	}
	if _, ok := e.Join(ctx, r); !ok || calls.Load() != 1 {
		t.Fatalf("hit=%v calls=%d", ok, calls.Load())
	}
}

func TestScopeIsolationAndReturnedCopies(t *testing.T) {
	e := New(nil)
	ctx := t.Context()
	r := fileRequest()
	p := e.Prefetch(ctx, r, readV1)
	await(t, p.done)
	for i, change := range []func(*Request){
		func(r *Request) { r.Owner.TenantID += "x" }, func(r *Request) { r.Owner.UserID += "x" },
		func(r *Request) { r.SessionID += "x" }, func(r *Request) { r.AgentID += "x" },
		func(r *Request) { r.Profile += "x" }, func(r *Request) { r.Snapshot += "x" },
		func(r *Request) { r.RunID += "x" }, func(r *Request) { r.Step++ },
		func(r *Request) { r.Name += "x" }, func(r *Request) { r.Arguments = `{}` },
		func(r *Request) { r.RemoteHTTP = true }, func(r *Request) { r.Effect = api.ExternalMutation },
		func(r *Request) { r.Generation = func(context.Context) (uint64, bool, error) { return 2, true, nil } },
	} {
		other := r
		change(&other)
		if _, ok := e.Join(ctx, other); ok {
			t.Fatalf("scope change %d returned data", i)
		}
	}
	e.Prefetch(ctx, r, readV1)
	var group sync.WaitGroup
	for range 24 {
		group.Add(1)
		go func() {
			defer group.Done()
			got, ok := e.Join(ctx, r)
			if !ok || string(got) != `"v1"` {
				t.Error("shared result mutated")
				return
			}
			got[0] = 'x'
		}()
	}
	group.Wait()
}

func TestCanonicalArguments(t *testing.T) {
	for _, bad := range []string{`null`, `[]`, `{"a":1`, `{} {}`, `{"a":1,"a":2}`, `{"a":[{"x":1,"X":2}]}`, `{"x":"\ud800"}`, strings.Repeat(" ", 64<<10) + "{}"} {
		if _, ok := argumentHash(bad); ok {
			t.Error("ambiguous or incomplete arguments accepted")
		}
	}
	a, ok := argumentHash(`{"nested":[9007199254740992]}`)
	b, ok2 := argumentHash(`{"nested":[9007199254740993]}`)
	if !ok || !ok2 || a == b {
		t.Fatal("integer precision lost")
	}
}
