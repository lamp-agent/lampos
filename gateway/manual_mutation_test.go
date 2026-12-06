package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
)

type manualMutationFixture struct {
	db                   *store.Memory
	primary, task, other harness.Session
}

func newManualMutationFixture(t *testing.T) *manualMutationFixture {
	t.Helper()
	db := store.NewMemory()
	dot, primary, err := db.EnsureDot(t.Context(), api.Scope{TenantID: "one", UserID: "reader"})
	if err != nil {
		t.Fatal(err)
	}
	_, other, err := db.EnsureDot(t.Context(), api.Scope{TenantID: "two", UserID: "reader"})
	if err != nil {
		t.Fatal(err)
	}
	task, err := harness.Manual(dot, newUUID(), harness.Task)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.CreateTask(t.Context(), task); err != nil {
		t.Fatal(err)
	}
	return &manualMutationFixture{db: db, primary: primary, task: task, other: other}
}

// The public gateway has no local repository. Its mutation markers must reach
// the runtime through the same authenticated control RPC as session access.
func (f *manualMutationFixture) gateway(t *testing.T, adapter *handsAdapter) http.Handler {
	t.Helper()
	secret := strings.Repeat("r", 32)
	rt := &service{roles: Roles{Harness: true}, config: Config{internalOnly: true}, internalToken: secret,
		repo: f.db, agents: f.db.AgentRegistry(), runs: f.db, admission: store.NewMemoryAdmission()}
	ready := func() bool { return true }
	runtime := httptest.NewServer(rt.handler(ready))
	t.Cleanup(runtime.Close)
	brain, err := newBrainClient(runtime.URL, secret)
	if err != nil {
		t.Fatal(err)
	}
	gw := &service{roles: Roles{Gateway: true}, hands: adapter, brain: brain,
		access: &access{signingKey: []byte(strings.Repeat("s", 32)), keys: []credentials{
			{owner: f.primary.Owner, digest: sha256.Sum256([]byte("owner"))},
			{owner: f.other.Owner, digest: sha256.Sum256([]byte("other"))},
		}}}
	t.Cleanup(gw.close)
	return gw.handler(ready)
}

func (f *manualMutationFixture) generation(t *testing.T, s harness.Session, wantUsable bool) uint64 {
	t.Helper()
	n, usable, err := f.db.MutationGeneration(t.Context(), s.Owner, s.ID)
	if err != nil || usable != wantUsable {
		t.Fatalf("generation %d usable=%v, want %v (err=%v)", n, usable, wantUsable, err)
	}
	return n
}

func TestManualDesktopMutationAcrossRuntime(t *testing.T) {
	f := newManualMutationFixture(t)
	adapter, _, _ := handsFixture(t)
	gateway := f.gateway(t, adapter)
	closed := make(chan struct{}, 2)
	front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() { closed <- struct{}{} }()
		gateway.ServeHTTP(w, r)
	}))
	defer front.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	initial := f.generation(t, f.primary, true)
	unrelated := f.generation(t, f.other, true)
	requestAPI(t, gateway, "POST", "/v1/me/computer/takeover?session_id="+f.primary.ID, "other", "", "", 404)
	for _, mode := range []string{"view", "takeover"} {
		res := requestAPI(t, gateway, "POST", "/v1/me/computer/"+mode+"?session_id="+f.primary.ID, "owner", "", "", 200)
		var lease struct {
			URL          string   `json:"url"`
			Subprotocols []string `json:"subprotocols"`
		}
		if json.Unmarshal(res.Body.Bytes(), &lease) != nil || lease.URL == "" || len(lease.Subprotocols) != 2 {
			t.Fatal("invalid desktop lease")
		}
		if f.generation(t, f.primary, true) != initial {
			t.Fatal("issuing a ticket fenced a workspace before any active connection")
		}
		conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(front.URL, "http")+lease.URL, &websocket.DialOptions{Subprotocols: lease.Subprotocols})
		if err != nil {
			t.Fatal(err)
		}
		defer conn.CloseNow()
		// The echo establishes that both WebSocket hops are already relaying.
		if err := conn.Write(ctx, websocket.MessageBinary, []byte("frame")); err != nil {
			t.Fatal(err)
		}
		kind, data, err := conn.Read(ctx)
		if err != nil || kind != websocket.MessageBinary || string(data) != "frame" {
			t.Fatal("desktop relay did not open", err)
		}
		during := f.generation(t, f.primary, mode == "view")
		if f.generation(t, f.task, mode == "view") != during || f.generation(t, f.other, true) != unrelated {
			t.Fatal("desktop mutation did not respect the shared owner workspace")
		}
		_ = conn.CloseNow()
		select {
		case <-closed:
		case <-ctx.Done():
			t.Fatal("desktop relay did not release the connection")
		}
		after := f.generation(t, f.primary, true)
		if mode == "view" && (during != initial || after != initial) || mode == "takeover" && (during <= initial || after <= during) {
			t.Fatalf("%s generation before=%d during=%d after=%d", mode, initial, during, after)
		}
	}
}

func TestManualWorkspaceMutationAcrossRuntime(t *testing.T) {
	f := newManualMutationFixture(t)
	other := f.generation(t, f.other, true)
	var calls atomic.Int32
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, usable, err := f.db.MutationGeneration(r.Context(), f.primary.Owner, f.primary.ID); err != nil || usable {
			t.Error("shared workspace remained eligible during maintenance", err)
		}
		switch calls.Add(1) {
		case 1:
			if r.URL.Path != "/v1/hands/computer/reset" {
				t.Error("expected computer reset")
			}
		case 2:
			if r.URL.Path != "/v1/hands/workspace/purge" {
				t.Error("expected workspace purge")
			}
			w.WriteHeader(http.StatusConflict)
			return
		case 3:
			if r.URL.Path != "/v1/hands/workspace/purge" {
				t.Error("expected purge retry")
			}
		default:
			t.Error("unexpected maintenance request")
		}
		_, _ = io.WriteString(w, "{}")
	}))
	defer host.Close()
	client, err := hands.NewClient(host.URL, "fixture", host.Client())
	if err != nil {
		t.Fatal(err)
	}
	gateway := f.gateway(t, &handsAdapter{defaultClient: client})
	before := f.generation(t, f.primary, true)
	purge := "/v1/sessions/" + f.task.ID + "?purge_workspace=true"
	requestAPI(t, gateway, "DELETE", purge, "other", "", "", 404)
	requestAPI(t, gateway, "POST", "/v1/computer/reset", "owner", `{"invalid":true}`, "", 400)
	if f.generation(t, f.primary, true) != before || calls.Load() != 0 {
		t.Fatal("invalid request touched the workspace")
	}
	for _, op := range []struct {
		method, path string
		status       int
	}{
		{"POST", "/v1/computer/reset", 204}, {"DELETE", purge, 409}, {"DELETE", purge, 204},
	} {
		requestAPI(t, gateway, op.method, op.path, "owner", "", "", op.status)
		after := f.generation(t, f.primary, true)
		if after <= before || f.generation(t, f.other, true) != other {
			t.Fatalf("maintenance status %d did not invalidate only the owner's workspace", op.status)
		}
		before = after
	}
	if calls.Load() != 3 {
		t.Fatal("missing or duplicate computer mutation")
	}
}
