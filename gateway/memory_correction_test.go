package gateway

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/store"
)

func TestMemoryCorrection(t *testing.T) {
	for _, mode := range []string{"local", "split", "postgres"} {
		t.Run(mode, func(t *testing.T) {
			if mode != "postgres" {
				h, repo := studioTestGateway(t, mode == "split")
				testCorrection(t, h, repo)
				testCorrectionOrigin(t, h, repo)
				return
			}
			dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
			if dsn == "" {
				t.Skip("set LAMP_TEST_POSTGRES_DSN")
			}
			db, err := sql.Open("postgres", agentFixturePostgres(t, dsn))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			repo := store.NewPostgres(db)
			host := &service{roles: Roles{Gateway: true, Harness: true}, repo: repo, db: db, access: studioAccess()}
			h := host.handler(func() bool { return true })
			testCorrection(t, h, repo)
			testCorrectionGraph(t, h, repo, db)
			testCorrectionWeaveRecovery(t, h, repo, db)
		})
	}
}

func testCorrection(t *testing.T, h http.Handler, repo store.Repository) {
	ctx := t.Context()
	const items = studioPath + "/items"
	const evidence = studioPath + "/evidence"
	newItem := func(text, kind, scope, agent string) studioItem {
		t.Helper()
		return studioJSON[studioItem](t, studioRequest(t, h, "POST", items, "owner", studioItemInput{Fact: text, Kind: kind, Scope: scope, AgentID: agent, Salience: 9}, 201))
	}
	list := func(query string) []studioItem {
		t.Helper()
		return studioJSON[studioPage](t, studioRequest(t, h, "GET", items+query, "owner", nil, 200)).Items
	}
	refs := func(id string) []api.EvidenceAnchor {
		t.Helper()
		return studioJSON[api.MemoryEvidenceList](t, studioRequest(t, h, "GET", evidence+"?memory_id="+id, "owner", nil, 200)).Items
	}
	item := newItem("Onyx 旧版 北区", "PROCEDURAL", harness.AgentScoped, api.DefaultAgentID)
	path := items + "/" + item.ID
	correct := path + "/correct"
	in := api.MemoryCorrection{ExpectedRevision: item.Revision, Fact: "Onyx 新版 南区"}
	if !in.Valid() {
		t.Fatal("missing active revision")
	}
	copy := newItem("ONYX  旧版 北区。", item.Kind, item.Scope, item.AgentID)
	global := newItem(item.Fact, item.Kind, harness.UserGlobal, "")
	semantic := newItem(item.Fact, "SEMANTIC", item.Scope, item.AgentID)
	for _, id := range []string{item.ID, copy.ID} {
		studioRequest(t, h, "POST", evidence, "owner", api.CreateMemoryEvidenceRequest{MemoryID: id, Modality: api.EvidenceArtifactChunk, Title: "Specification", ArtifactURI: "artifact://private/onyx", QuoteExcerpt: "source text", ContentSHA256: strings.Repeat("a", 64)}, 201)
	}
	const titleFilter = "?source_title=SPEC&agent_id=" + api.DefaultAgentID
	if len(list(titleFilter)) != 2 || len(list(titleFilter+"&kind=SEMANTIC")) != 0 || len(list(titleFilter+"&q=unknown")) != 0 ||
		len(list("?source_title=source+text")) != 0 || len(list("?source_title=private")) != 0 {
		t.Fatal("title search crossed a filter or searched private data")
	}
	for _, token := range []string{"other-user", "other-tenant"} {
		if rows := listStudioItems(t, h, token, titleFilter); len(rows) != 0 {
			t.Fatal("unauthorized title result")
		}
	}
	for _, bad := range []string{"?source_title=+", "?source_title=x&source_title=y", "?source_title=" + strings.Repeat("a", 257)} {
		studioRequest(t, h, "GET", items+bad, "owner", nil, 400)
	}
	dot, session, err := repo.EnsureDot(ctx, studioOwner)
	if err != nil {
		t.Fatal(err)
	}
	generation, err := repo.MemoryGeneration(ctx, session)
	if err != nil {
		t.Fatal(err)
	}
	studioRequest(t, h, "POST", correct, "", in, 401)
	for _, token := range []string{"other-user", "other-tenant"} {
		studioRequest(t, h, "POST", correct, token, in, 404)
	}
	studioRequest(t, h, "POST", correct+"?agent_id=ignored", "owner", in, 400)
	studioRequest(t, h, "POST", correct, "owner", api.MemoryCorrection{ExpectedRevision: copy.Revision, Fact: in.Fact}, 409)
	studioRequest(t, h, "POST", correct, "owner", api.MemoryCorrection{ExpectedRevision: item.Revision, Fact: item.Fact}, 400)
	for _, raw := range []string{
		`{"fact":"oops"}`, `{"expected_revision":"bad","fact":"oops"}`,
		`{"expected_revision":"` + item.Revision + `","fact":"oops","scope":"USER_GLOBAL"}`,
		`{"expected_revision":"` + item.Revision + `","fact":"oops","fact":"twice"}`,
		`{"expected_revision":"` + item.Revision + `","FACT":"oops"}`,
		`{"expected_revision":"` + item.Revision + `","fact":"` + strings.Repeat("界", 683) + `"}`,
	} {
		requestAPI(t, h, "POST", correct, "owner", raw, "", 400)
	}
	resp := studioRequest(t, h, "POST", correct, "owner", in, 200)
	current := studioJSON[studioItem](t, resp)
	if resp.Header().Get("Cache-Control") != "no-store" || strings.Contains(resp.Body.String(), "旧版") || strings.Contains(resp.Body.String(), "source text") ||
		current.ID == item.ID || current.Scope != item.Scope || current.AgentID != item.AgentID || current.Kind != item.Kind || current.Fact != in.Fact || current.Salience != item.Salience ||
		current.Revision == "" || current.Revision == item.Revision || current.EvidenceCount != 0 || current.Evidence != nil || len(refs(current.ID)) != 0 {
		t.Fatal("correction changed scope, copied evidence or omitted its fresh revision")
	}
	if after, err := repo.MemoryGeneration(ctx, session); err != nil || after <= generation {
		t.Fatalf("generation unchanged: %d -> %d, %v", generation, after, err)
	}
	replay := studioJSON[studioItem](t, studioRequest(t, h, "POST", correct, "owner", in, 200))
	if replay.ID != current.ID {
		t.Fatal("lost response created a second replacement")
	}
	conflict := studioRequest(t, h, "POST", correct, "owner", api.MemoryCorrection{ExpectedRevision: item.Revision, Fact: "Onyx stale"}, 409)
	if strings.Contains(conflict.Body.String(), "新版") || strings.Contains(conflict.Body.String(), "旧版") {
		t.Fatal("stale write leaked conflict text")
	}
	visible := func(rows []studioItem) map[string]studioItem {
		out := map[string]studioItem{}
		for _, row := range rows {
			out[row.ID] = row
		}
		return out
	}
	live := visible(list(""))
	if len(live) != 3 || live[global.ID].Fact != global.Fact || live[semantic.ID].Fact != semantic.Fact || live[current.ID].Fact != current.Fact {
		t.Fatal("correction left active copies or modified a different scope or kind")
	}
	past := visible(list("?history=true"))
	if len(list(titleFilter)) != 0 || len(list(titleFilter+"&history=true")) != 2 {
		t.Fatal("historical titles leaked to active search or disappeared from history")
	}
	prior := past[item.ID]
	if len(past) != 5 || !prior.Corrected || prior.Merged || !past[copy.ID].Merged || prior.SupersededByID != current.ID || prior.Revision != "" ||
		prior.SupersededAt == nil || !prior.SupersededAt.Equal(current.ValidFrom) || prior.EvidenceCount != 1 || len(refs(item.ID)) != 1 || len(refs(copy.ID)) != 1 {
		t.Fatal("missing predecessor lineage or original evidence")
	}
	after := visible(list("?history=true&" + studioRange("valid", current.ValidFrom, current.ValidFrom.Add(time.Minute))))
	if len(after) != 3 || after[current.ID].ID == "" || after[item.ID].ID != "" || after[copy.ID].ID != "" {
		t.Fatal("correction did not close the old interval")
	}
	studioRequest(t, h, "DELETE", path, "owner", nil, 404)
	studioRequest(t, h, "DELETE", items+"/"+current.ID+"?history=true", "owner", nil, 404)
	studioRequest(t, h, "DELETE", path+"?history=true&history=false", "owner", nil, 400)
	for _, token := range []string{"other-user", "other-tenant"} {
		studioRequest(t, h, "DELETE", path+"?history=true", token, nil, 404)
	}
	studioRequest(t, h, "DELETE", path+"?history=true", "owner", nil, 204)
	studioRequest(t, h, "DELETE", path+"?history=true", "owner", nil, 404)
	studioRequest(t, h, "POST", correct, "owner", in, 404)
	history := visible(list("?history=true"))
	if len(list(titleFilter+"&history=true")) != 0 {
		t.Fatal("forgotten title still searchable")
	}
	if len(history) != 3 || history[current.ID].ID == "" || len(refs(item.ID))+len(refs(copy.ID)) > 0 {
		t.Fatal("forgotten predecessor or copies leaked into history, or active successor lost")
	}
	for _, id := range []string{item.ID, copy.ID} {
		err := repo.Put(ctx, harness.Memory{Owner: studioOwner, ID: id, DotID: dot.ID, Scope: item.Scope, AgentID: item.AgentID, Fact: item.Fact})
		if !errors.Is(err, api.ErrConflict) {
			t.Fatalf("forgotten ID reused: %v", err)
		}
	}
	// Different edits to one active revision race on the actual HTTP path.
	results := make(chan *httptest.ResponseRecorder, 2)
	var writers sync.WaitGroup
	for i := 0; i < 2; i++ {
		raw, err := json.Marshal(api.MemoryCorrection{ExpectedRevision: current.Revision, Fact: fmt.Sprintf("Onyx final %d", i)})
		if err != nil {
			t.Fatal(err)
		}
		writers.Add(1)
		go func() {
			defer writers.Done()
			req := httptest.NewRequest("POST", items+"/"+current.ID+"/correct", strings.NewReader(string(raw)))
			req.Header.Set("Authorization", "Bearer owner")
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			results <- rec
		}()
	}
	writers.Wait()
	close(results)
	var statuses []int
	var winner studioItem
	for rec := range results {
		statuses = append(statuses, rec.Code)
		if rec.Code == 200 {
			winner = studioJSON[studioItem](t, rec)
		}
	}
	sort.Ints(statuses)
	if statuses[0] != 200 || statuses[1] != 409 || winner.ID == "" {
		t.Fatalf("conditional writes: %v", statuses)
	}
	studioRequest(t, h, "DELETE", items+"/"+winner.ID, "owner", nil, 204)
	previous := visible(list("?history=true"))[current.ID]
	if !previous.Corrected || previous.SupersededByID != "" {
		t.Fatal("deleted successor still visible from predecessor")
	}
	studioRequest(t, h, "POST", items+"/"+current.ID+"/correct", "owner", api.MemoryCorrection{ExpectedRevision: current.Revision, Fact: winner.Fact}, 409)
	studioRequest(t, h, "DELETE", items+"/"+current.ID+"?history=true", "owner", nil, 204)

	// A stable tool operation may update a fact in place. The ID alone
	// cannot distinguish our stale editor from the current observation.
	stale := newItem("Dispatch Monday", "SEMANTIC", harness.UserGlobal, "")
	if err := repo.Put(ctx, harness.Memory{ID: stale.ID, Owner: studioOwner, DotID: dot.ID, Scope: stale.Scope,
		Kind: stale.Kind, ValidFrom: stale.ValidFrom, Fact: "Dispatch Tuesday"}); err != nil {
		t.Fatal(err)
	}
	updated := list("?q=Dispatch")
	if len(updated) != 1 || updated[0].ID != stale.ID || updated[0].Revision == stale.Revision {
		t.Fatal("in-place rewrite did not change the revision")
	}
	studioRequest(t, h, "POST", items+"/"+stale.ID+"/correct", "owner", api.MemoryCorrection{ExpectedRevision: stale.Revision, Fact: "Dispatch Wednesday"}, 409)
}

func testCorrectionOrigin(t *testing.T, h http.Handler, repo *store.Memory) {
	ctx := t.Context()
	dot, s, err := repo.EnsureDot(ctx, studioOwner)
	if err != nil {
		t.Fatal(err)
	}
	const statement = "A private sentence that must not be returned."
	evt, err := repo.AppendEvent(ctx, harness.SessionEvent{ID: newUUID(), DotID: dot.ID, SessionID: s.ID, Owner: s.Owner, Role: api.User, Modality: api.Text, Text: statement}, 0)
	if err != nil {
		t.Fatal(err)
	}
	row := harness.Memory{ID: newUUID(), Owner: s.Owner, DotID: dot.ID, Scope: harness.UserGlobal, Fact: "Meeting Thursday", SourceSessionID: s.ID, SourceStart: evt.Seq, SourceEnd: evt.Seq}
	if err := repo.Put(ctx, row); err != nil {
		t.Fatal(err)
	}
	read := func() studioItem {
		t.Helper()
		resp := studioRequest(t, h, "GET", studioPath+"/items?q=Thursday&history=true", "owner", nil, 200)
		page := studioJSON[studioPage](t, resp)
		if len(page.Items) != 1 || strings.Contains(resp.Body.String(), statement) {
			t.Fatal("unexpected memory source disclosure")
		}
		old := page.Items[0]
		if old.Evidence == nil || old.Evidence.SessionID != s.ID || old.Evidence.Start != evt.Seq || old.Evidence.End != evt.Seq {
			t.Fatal("missing verified source")
		}
		return old
	}
	before := read()
	body := api.MemoryCorrection{ExpectedRevision: before.Revision, Fact: "Meeting Saturday"}
	active := studioJSON[studioItem](t, studioRequest(t, h, "POST", studioPath+"/items/"+row.ID+"/correct", "owner", body, 200))
	if active.Evidence != nil || !read().Corrected {
		t.Fatal("misattributed the previous statement to the new version")
	}
}

func TestMemoryStudioAgentFilterBeforeLimit(t *testing.T) {
	h, _ := studioTestGateway(t, false)
	target := createStudioItem(t, h, "owner", "A single scoped note", "SEMANTIC", harness.AgentScoped, api.DefaultAgentID, 7)
	for i := 0; i <= 100; i++ {
		createStudioItem(t, h, "owner", fmt.Sprintf("Global note %d", i), "SEMANTIC", harness.UserGlobal, "", 4)
	}
	got := listStudioItems(t, h, "owner", "?agent_id="+api.DefaultAgentID+"&limit=1")
	if len(got) != 1 || got[0].ID != target.ID {
		t.Fatal("applied the owner limit before agent filtering")
	}
}

func TestMemoryCorrectionOwnerOnly(t *testing.T) {
	for _, managed := range []bool{false, true} {
		_, h, _, owner, key, _ := newBusinessPaaSFixture(t, managed, "agent-a")
		const items = studioPath + "/items"
		call := func(method, path, body string, want int) *httptest.ResponseRecorder {
			t.Helper()
			req := httptest.NewRequest(method, path, strings.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-Lamp-App-Key", key)
			req.Header.Set("X-Lamp-User-ID", owner.UserID)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != want {
				t.Fatalf("%s %s status %d, want %d", method, path, rec.Code, want)
			}
			return rec
		}
		created := studioJSON[studioItem](t, call("POST", items, `{"fact":"Scoped","agent_id":"agent-a"}`, 201))
		path := items + "/" + created.ID
		call("POST", path+"/correct", `{"expected_revision":"`+created.Revision+`","fact":"No change allowed"}`, 403)
		call("GET", items+"?source_title=private", "", 403)
		call("GET", path+"/uses", "", 403)
		call("GET", path+"/uses?history=true", "", 403)
		call("DELETE", path+"?history=true", "", 403)
		got := studioJSON[studioPage](t, call("GET", items, "", 200))
		if len(got.Items) != 1 || got.Items[0].Fact != created.Fact {
			t.Fatal("application changed a personal memory")
		}
	}
}

type editWhileRanking struct{ edit func() }

func (r editWhileRanking) Rerank(_ context.Context, _ string, docs []string) ([]float64, error) {
	r.edit()
	return make([]float64, len(docs)), nil
}

func testCorrectionGraph(t *testing.T, h http.Handler, repo store.Repository, db *sql.DB) {
	ctx := t.Context()
	const items = studioPath + "/items"
	const fact = "Sable moved to Oslo"
	old := studioJSON[studioItem](t, studioRequest(t, h, "POST", items, "owner", studioItemInput{Fact: fact, Scope: harness.UserGlobal, Kind: "SEMANTIC", Salience: 7}, 201))
	createStudioItem(t, h, "owner", "Sable travels monthly", "SEMANTIC", harness.UserGlobal, "", 4)
	dot, session, err := repo.EnsureDot(ctx, studioOwner)
	if err != nil {
		t.Fatal(err)
	}
	session.AgentID, session.AgentVersion = api.DefaultAgentID, 1
	event, err := repo.AppendEvent(ctx, harness.SessionEvent{ID: newUUID(), Owner: session.Owner, DotID: dot.ID, SessionID: session.ID, Role: api.User, Text: fact, Modality: api.Text}, 0)
	if err != nil {
		t.Fatal(err)
	}
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`UPDATE memories SET embedding='[1,0]'::vector,source_session_id=$2,source_start_seq=$3,source_end_seq=$3 WHERE id=$1`, old.ID, session.ID, event.Seq)
	exec(`INSERT INTO episodic_digests(session_id,start_seq,end_seq,content,start_at,end_at) VALUES($1,$2,$2,$3,now(),now())`, session.ID, event.Seq, fact)
	exec(`INSERT INTO memory_entities (dot_id,scope,canonical_name,entity_type,normalized_name,summary,normalized_aliases)
 VALUES($1,'USER_GLOBAL','Sable','PERSON','sable',$2,ARRAY['osloalias']),($1,'USER_GLOBAL','Oslo','PLACE','oslo','','{}'),
 ($1,'USER_GLOBAL','Mars','PERSON','mars','','{}')`, dot.ID, fact)
	exec(`INSERT INTO memory_entity_vectors(entity_id,embedding)
 SELECT id,array_fill(1::real,ARRAY[1536])::vector::halfvec FROM memory_entities WHERE dot_id=$1 AND normalized_name='sable'`, dot.ID)
	exec(`INSERT INTO memory_edges(dot_id,scope,source_entity_id,target_entity_id,relation,fact,source_memory_id)
 SELECT a.dot_id,'USER_GLOBAL',a.id,b.id,v.rel,v.fact,v.src FROM memory_entities a JOIN memory_entities b USING(dot_id)
 JOIN (VALUES ('lives','Oslo was selected',$2::uuid,'oslo'), ('moves',$3::text,NULL::uuid,'oslo'),('knows','Sable knows Mars',NULL::uuid,'mars')) v(rel,fact,src,name)
 ON b.normalized_name=v.name WHERE a.dot_id=$1 AND a.normalized_name='sable'`, dot.ID, old.ID, fact)
	reader := memory.Postgres{DB: db}
	search := func(q memory.Query) []harness.Memory {
		t.Helper()
		rows, err := reader.HybridSearch(ctx, session, true, q)
		if err != nil {
			t.Fatal(err)
		}
		return rows
	}
	ranks, err := reader.PrefetchLexical(ctx, session, true, "Oslo")
	if err != nil || len(ranks) != 1 || ranks[0] != old.ID || len(search(memory.Query{Text: "osloalias"})) == 0 {
		t.Fatalf("missing prior evidence or alias, %v", err)
	}
	var before, after int
	gen := func(dest *int) {
		t.Helper()
		if err := db.QueryRowContext(ctx, `SELECT memory_forget_gen FROM users u JOIN dots d ON d.user_id=u.id WHERE d.id=$1`, dot.ID).Scan(dest); err != nil {
			t.Fatal(err)
		}
	}
	gen(&before)
	var current studioItem
	edit := func() {
		response := studioRequest(t, h, "POST", items+"/"+old.ID+"/correct", "owner", api.MemoryCorrection{ExpectedRevision: old.Revision, Fact: "Sable moved to Milan"}, 200)
		current = studioJSON[studioItem](t, response)
	}
	rows := search(memory.Query{Text: "Sable", Reranker: editWhileRanking{edit}})
	gen(&after)
	if current.ID == "" || current.Evidence != nil || after <= before {
		t.Fatal("missing correction fence or inherited conversation evidence")
	}
	fresh := false
	for _, r := range rows {
		if strings.Contains(r.Fact, "Oslo") {
			t.Fatal("stale rerank result escaped")
		}
		fresh = fresh || r.ID == current.ID
	}
	if !fresh {
		t.Fatal("current result was not refreshed")
	}
	if found, err := reader.HasVectors(ctx, session, true, false); err != nil || found {
		t.Fatalf("stale vector after correction: %v, %v", found, err)
	}
	for _, q := range []memory.Query{{Text: "Oslo"}, {Text: "osloalias"}, {LexicalIDs: ranks, GraphText: "Oslo"}} {
		if rows := search(q); len(rows) > 0 {
			t.Fatalf("superseded fact or graph projection reappeared: %v", rows)
		}
	}
	if episodes, err := reader.RecallEpisodes(ctx, session, true, "Oslo"); err != nil || len(episodes) > 0 {
		t.Fatalf("stale episode: %v", err)
	}
	graph := studioJSON[studioGraph](t, studioRequest(t, h, "GET", studioPath+"/graph?q=Sable", "owner", nil, 200))
	if len(graph.Edges) != 1 || graph.Edges[0].Fact != "Sable knows Mars" {
		t.Fatalf("unrelated edge lost or stale edge exposed: %v", graph.Edges)
	}
	for _, e := range graph.Entities {
		if e.Summary != "" {
			t.Fatal("stale endpoint summary")
		}
	}
	if rows := search(memory.Query{Text: "Oslo", IncludeSupersededHistory: true}); len(rows) == 0 {
		t.Fatal("closed evidence unavailable in explicit history")
	}
	page := studioJSON[studioPage](t, studioRequest(t, h, "GET", items+"?q=Oslo&history=true", "owner", nil, 200))
	if len(page.Items) != 1 || page.Items[0].Evidence == nil || page.Items[0].Evidence.SessionID != session.ID {
		t.Fatal("predecessor lost conversation provenance")
	}
	studioRequest(t, h, "DELETE", items+"/"+old.ID+"?history=true", "owner", nil, 204)
	for _, q := range []memory.Query{{Text: "Oslo", IncludeSupersededHistory: true}, {Text: "osloalias", IncludeSupersededHistory: true}, {LexicalIDs: ranks, GraphText: "Oslo"}} {
		if rows := search(q); len(rows) > 0 {
			t.Fatal("forgotten predecessor visible")
		}
	}
	if rows := search(memory.Query{Text: "Milan"}); len(rows) != 1 || rows[0].ID != current.ID {
		t.Fatal("deleting predecessor affected current fact")
	}
}
