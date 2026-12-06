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
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
)

func TestPostgresGatewayResumeAfterStreamPruning(t *testing.T) {
	dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN")
	}
	db, err := sql.Open("postgres", agentFixturePostgres(t, dsn))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := t.Context()
	repo := store.NewPostgres(db)
	owner := api.Scope{TenantID: "retention", UserID: "reader"}
	_, session, err := repo.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	input := store.Run{Owner: owner, SessionID: session.ID, Input: json.RawMessage("{}")}
	if _, err = repo.CreateRun(ctx, input); err != nil {
		t.Fatal(err)
	}
	claim, err := repo.ClaimRun(ctx, "worker", time.Minute)
	if err != nil || claim == nil {
		t.Fatal("claim", err)
	}
	_, cursor, err := repo.WorkbenchHistory(ctx, owner, session.ID, 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range []store.RunEvent{
		{Type: "assistant.thinking.delta", Data: json.RawMessage(`{"text":"expired"}`)},
		{Type: "text.delta", Data: json.RawMessage(`{"text":"retained"}`)},
	} {
		if err := repo.AppendRunEvent(ctx, *claim, e); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := repo.CancelRun(ctx, owner, claim.ID); err != nil {
		t.Fatal(err)
	}
	call := harness.SessionEvent{ID: newUUID(), SessionID: session.ID, DotID: session.DotID, Owner: owner,
		Modality: api.AudioCall, Role: api.User, Text: "canonical turn", Call: &harness.CallTurn{CallID: newUUID(), TurnID: "one"}}
	if _, err := repo.AppendEvent(ctx, call, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE stream_archive_watermarks SET archived_before_at=clock_timestamp(),archive_snapshot=pg_current_snapshot()`); err != nil {
		t.Fatal(err)
	}
	var pruned int
	if err := db.QueryRowContext(ctx, `SELECT lamp_prune_archived_streams(now(),20)`).Scan(&pruned); err != nil || pruned != 2 {
		t.Fatalf("pruned events = %d, %v", pruned, err)
	}
	if _, err := repo.CreateRun(ctx, input); err != nil {
		t.Fatal(err)
	}

	s := &service{roles: Roles{Gateway: true, Harness: true}, repo: repo, runs: repo, workbenchHistory: repo,
		access: &access{keys: []credentials{{owner: owner, digest: sha256.Sum256([]byte("user"))}}}}
	host := httptest.NewServer(s.handler(func() bool { return true }))
	defer host.Close()
	deadline, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(deadline, "GET", host.URL+agentAPIPrefix+"/sessions/"+session.ID+"/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer user")
	req.Header.Set("Last-Event-ID", strconv.FormatUint(cursor, 10))
	res, err := host.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatal(res.Status)
	}
	want := []string{"agent.stream.cursor", "agent.message.delta", "agent.run.status", "agent.session.call_turn", "agent.run.status"}
	scanner := bufio.NewScanner(res.Body)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		var frame workbenchStreamEvent
		if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &frame); err != nil {
			t.Fatal(err)
		}
		cursor++
		if frame.Seq != cursor || frame.Type != want[0] || frame.SessionID != session.ID ||
			frame.Type == "agent.stream.cursor" && (frame.RunID != "" || len(frame.Data) != 0) ||
			frame.Type == "agent.message.delta" && !strings.Contains(string(frame.Data), "retained") ||
			frame.Type == "agent.session.call_turn" && !strings.Contains(string(frame.Data), call.ID) {
			t.Fatalf("expected %d %s, got %+v", cursor, want[0], frame)
		}
		want = want[1:]
		if len(want) == 0 {
			return
		}
	}
	t.Fatalf("stream stopped after %d, missing %v: %v", cursor, want, scanner.Err())
}
