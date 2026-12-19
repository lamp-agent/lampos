package gateway

import (
	"bufio"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store"
)

func TestRunWatermarkFanout(t *testing.T) {
	b := newRunWatermarks(nil, Roles{Gateway: true, Harness: true})
	defer b.close()
	a, leave := b.watch("session")
	peer, leavePeer := b.watch("session")
	other, leaveOther := b.watch("another")
	for i := range 100 {
		b.enqueue(store.RunWatermark{SessionID: "session", RunID: "run", Seq: uint64(i + 1)})
	}
	if len(a) != 1 || len(peer) != 1 || len(other) != 0 {
		t.Fatal("wakeups must be coalesced per reader and scoped to a session")
	}
	leave()
	leavePeer()
	leaveOther()
	if len(b.watches) != 0 {
		t.Fatal("leaked closed watchers")
	}
}

func TestLocalRunWatermarks(t *testing.T) {
	for _, roles := range []Roles{{Gateway: true}, {Harness: true}, {Realtime: true}} {
		if newRunWatermarks(nil, roles) != nil {
			t.Fatalf("unexpected local watermarks for %v", roles)
		}
	}
	b := newRunWatermarks(nil, Roles{Gateway: true, Harness: true, Realtime: true})
	defer b.close()
	if b == nil || b.cancel != nil || b.queue != nil {
		t.Fatal("expected in-process journal notifications")
	}
	ch, leave := b.watch("session")
	b.enqueue(store.RunWatermark{SessionID: "session", Seq: 1})
	b.enqueue(store.RunWatermark{SessionID: "session", RunID: "run"})
	if len(ch) != 0 {
		t.Fatal("incomplete watermark woke a reader")
	}
	leave()
	b.enqueue(store.RunWatermark{SessionID: "session", RunID: "run", Seq: 1})
	if len(ch) != 0 {
		t.Fatal("unsubscribed reader received a watermark")
	}
}

// Exercise the neutral SSE used by the BFF through a separate Gateway and
// Runtime. Neither process shares the writer's pool or any in-memory signals.
func TestRunWatermarkAcrossReplicas(t *testing.T) {
	dsn, addr := os.Getenv("LAMP_TEST_POSTGRES_DSN"), os.Getenv("LAMP_TEST_VALKEY_ADDR")
	if dsn == "" || addr == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN and LAMP_TEST_VALKEY_ADDR")
	}
	dsn = agentFixturePostgres(t, dsn)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	pool := func() *sql.DB {
		db, err := sql.Open("postgres", dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		return db
	}
	db := pool()
	owner := api.Scope{TenantID: "watermark", UserID: newUUID()}
	repo := store.NewPostgres(db)
	_, room, err := repo.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = repo.CreateRun(ctx, store.Run{Owner: owner, SessionID: room.ID, Input: json.RawMessage(`{}`)}); err != nil {
		t.Fatal(err)
	}
	claim, err := repo.ClaimRun(ctx, "writer", time.Minute)
	if err != nil || claim == nil {
		t.Fatal("claim", err)
	}
	reader := store.NewPostgres(pool())
	token := strings.Repeat("r", 32)
	rt := &service{roles: Roles{Harness: true}, config: Config{internalOnly: true}, internalToken: token, repo: reader, runs: reader, workbenchHistory: reader}
	back := httptest.NewServer(rt.handler(func() bool { return true }))
	defer back.Close()
	brain, err := newBrainClient(back.URL, token)
	if err != nil {
		t.Fatal(err)
	}
	edge := &service{roles: Roles{Gateway: true}, brain: brain, access: &access{keys: []credentials{{owner: owner, digest: sha256.Sum256([]byte("user"))}}}}
	defer edge.close()
	if err := edge.connectCache(func(string) string { return "redis://" + addr }); err != nil {
		t.Fatal(err)
	}
	proxy, disconnect := interruptibleValkey(t, addr)
	writer := &service{roles: Roles{Harness: true}}
	defer writer.close()
	if err := writer.connectCache(func(string) string { return "redis://" + proxy }); err != nil {
		t.Fatal(err)
	}
	var committed time.Time
	writes := store.NewPostgresWithRunNotifier(db, func(mark store.RunWatermark) {
		committed = time.Now()
		writer.watermarks.enqueue(mark)
	})
	sub := edge.cache.Subscribe(ctx, runWatermarkChannel)
	defer sub.Close()
	if _, err := sub.ReceiveTimeout(ctx, 2*time.Second); err != nil {
		t.Fatal(err)
	}
	messages := sub.Channel()
	front := httptest.NewServer(edge.handler(func() bool { return true }))
	defer front.Close()
	req, err := http.NewRequestWithContext(ctx, "GET", front.URL+agentAPIPrefix+"/sessions/"+room.ID+"/stream?after_seq=2", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer user")
	res, err := front.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatal(res.Status)
	}
	sc := bufio.NewScanner(res.Body)
	read := func(seq uint64) {
		t.Helper()
		for sc.Scan() {
			if raw, ok := strings.CutPrefix(sc.Text(), "data: "); ok {
				var e workbenchStreamEvent
				if json.Unmarshal([]byte(raw), &e) != nil || e.Seq != seq || e.RunID != claim.ID || e.SessionID != room.ID || e.Type != "agent.message.delta" {
					t.Fatalf("unexpected neutral SSE at %d: %+v", seq, e)
				}
				return
			}
		}
		t.Fatal("stream ended", sc.Err())
	}
	delta := store.RunEvent{Type: "text.delta", Data: json.RawMessage(`{"text":"private body"}`)}
	if err := writes.AppendRunEvents(ctx, *claim, []store.RunEvent{delta, delta}); err != nil {
		t.Fatal(err)
	}
	read(3)
	read(4)
	// Leave scheduling headroom under -race while excluding a 250 ms poll.
	if elapsed := time.Since(committed); committed.IsZero() || elapsed >= 200*time.Millisecond {
		t.Fatalf("missed wakeup, elapsed %v", elapsed)
	} else {
		t.Logf("commit to authenticated SSE for both deltas: %v", elapsed)
	}
	for {
		var mark store.RunWatermark
		var payload string
		select {
		case <-ctx.Done():
			t.Fatal("missing committed watermark")
		case msg, ok := <-messages:
			if !ok {
				t.Fatal("subscription closed")
			}
			payload = msg.Payload
		}
		if err := json.Unmarshal([]byte(payload), &mark); err != nil || mark.SessionID != room.ID {
			continue // Other tests may share this Valkey.
		}
		want, _ := json.Marshal(store.RunWatermark{SessionID: room.ID, RunID: claim.ID, Seq: 4})
		if payload != string(want) {
			t.Fatal("expected only the last committed watermark")
		}
		break
	}
	disconnect()
	if err := writes.AppendRunEvent(ctx, *claim, delta); err != nil {
		t.Fatal(err)
	}
	read(5)
	t.Logf("commit to SSE after loss of publisher: %v", time.Since(committed))
}
