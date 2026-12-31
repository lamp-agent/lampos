package gateway

import (
	"context"
	"database/sql"
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

type correctionWeaveFixture struct {
	providers.Loopback
	prompts, embeds int
	edit            func()
}

func (f *correctionWeaveFixture) Complete(_ context.Context, _ providers.ChatRequest) (providers.ChatResult, error) {
	f.prompts++
	text := `{"operations":[{"type":"ADD_FACT","content":"Ship cargo to Oslo"}],"episodic_digest":"Oslo is the destination"}`
	if f.prompts > 1 {
		text = `{"operations":[]}`
	}
	return providers.ChatResult{Message: providers.Message{Role: api.Assistant, Parts: []providers.Part{{Text: text}}}}, nil
}

func (f *correctionWeaveFixture) Embed(_ context.Context, texts []string) ([][]float32, providers.Usage, error) {
	f.embeds++
	if f.embeds == 2 {
		f.edit()
	}
	out := make([][]float32, len(texts))
	for i := range texts {
		out[i] = []float32{1, 0}
	}
	return out, providers.Usage{}, nil
}

func testCorrectionWeaveRecovery(t *testing.T, h http.Handler, repo store.Repository, db *sql.DB) {
	ctx := t.Context()
	const items = studioPath + "/items"
	const person = "other-user"
	create := func(fact string) studioItem {
		t.Helper()
		return studioJSON[studioItem](t, studioRequest(t, h, "POST", items, person, studioItemInput{Fact: fact, Kind: "SEMANTIC", Scope: harness.UserGlobal}, 201))
	}
	old, copy := create("Echo ships to Oslo"), create("ECHO  ships to Oslo.")
	dot, s, err := repo.EnsureDot(ctx, studioOtherUser)
	if err != nil {
		t.Fatal(err)
	}
	s.AgentID, s.AgentVersion = api.DefaultAgentID, 1
	exec := func(text string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, text, args...); err != nil {
			t.Fatal(err)
		}
	}
	appendStatement := func(seq uint64, text string) {
		t.Helper()
		_, err := repo.AppendEvent(ctx, harness.SessionEvent{ID: newUUID(), DotID: dot.ID, SessionID: s.ID, Owner: s.Owner, Role: api.User, Modality: api.Text, Text: text}, seq-1)
		if err != nil {
			t.Fatal(err)
		}
	}
	// Two paraphrased source statements and a detached, spacing-normalized
	// copy predate the edit. Only the next fresh statement can be re-extracted.
	appendStatement(1, "Use our Nordic distribution center.")
	appendStatement(2, "Send the order to the Norwegian capital.")
	appendStatement(3, "Recall that Echo   SHIPS to Oslo.")
	for i, id := range []string{old.ID, copy.ID} {
		exec(`UPDATE memories SET source_session_id=$2,source_start_seq=$3,source_end_seq=$3 WHERE id=$1`, id, s.ID, i+1)
	}
	claim := func() memory.Lease {
		r := memory.Lease{RunID: newUUID(), Owner: "weaver", Epoch: 1}
		exec(`INSERT INTO agent_runs(id,user_id,tenant_subject,dot_id,session_id,mode,status,input,lease_owner,lease_epoch,lease_expires_at,origin,run_kind)
 SELECT $1,d.user_id,$2,d.id,$3,'immediate','RUNNING','{}',$4,1,now()+interval '2 minutes','MEMORY_WEAVE','MEMORY_WEAVE' FROM dots d WHERE d.id=$5`, r.RunID, []byte(s.Owner.TenantID), s.ID, r.Owner, dot.ID)
		return r
	}
	claim1 := claim()
	f := &correctionWeaveFixture{edit: func() {
		// Second embedding call happens after the extraction plan was saved.
		studioRequest(t, h, "POST", items+"/"+old.ID+"/correct", person, api.MemoryCorrection{ExpectedRevision: old.Revision, Fact: "Echo ships to Milan"}, 200)
	}}
	w := memory.Weaver{Store: memory.Postgres{DB: db}, Chat: f, Embedding: f}
	if err := w.Run(ctx, s, claim1, true, 1, 3); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("stale weaver accepted: %v", err)
	}
	claim1.Epoch++
	exec(`UPDATE agent_runs SET lease_epoch=$2 WHERE id=$1`, claim1.RunID, claim1.Epoch)
	if err := w.Run(ctx, s, claim1, true, 1, 3); err != nil {
		t.Fatal(err)
	}
	var clean bool
	err = db.QueryRowContext(ctx, `SELECT last_weaved_seq_no=3
 AND NOT EXISTS(SELECT FROM episodic_digests WHERE session_id=$1)
 AND NOT EXISTS(SELECT FROM memory_weave_plans WHERE run_id=$2 AND plan::text LIKE '%Oslo%')
 AND (SELECT count(*) FROM session_events WHERE session_id=$1)=3
 FROM sessions WHERE id=$1`, s.ID, claim1.RunID).Scan(&clean)
	results := listStudioItems(t, h, person, "")
	if err != nil || !clean || f.prompts != 1 || f.embeds != 2 || len(results) != 1 || !strings.Contains(results[0].Fact, "Milan") {
		t.Fatalf("re-extracted corrected source: clean=%t prompts=%d embeds=%d live=%d err=%v", clean, f.prompts, f.embeds, len(results), err)
	}
	exec(`UPDATE agent_runs SET status='COMPLETED',lease_owner=NULL,lease_expires_at=NULL WHERE id=$1`, claim1.RunID)
	appendStatement(4, old.Fact)
	if err := w.Run(ctx, s, claim(), true, 4, 4); err != nil || f.prompts != 2 {
		t.Fatalf("blocked later owner statement: prompts=%d err=%v", f.prompts, err)
	}
}
