package gateway

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/memory"
)

// Top-1 and hit@4 use answerable questions only. Strict accuracy includes
// empty answers and requires every expected assertion with no extra rows.
// A duplicate graph projection occupies a row, so it counts against precision.
type recallQuality struct {
	total, exact, answerable, top, hit, falsePositive, noise, rows int
	temporal, temporalExact, graph, graphExact                     int
}

func (q *recallQuality) observe(tc qualityCase, got []string) bool {
	q.total++
	want := strings.Fields(tc.want)
	if len(want) > 0 {
		q.answerable++
		for i, key := range got[:min(4, len(got))] {
			if slices.Contains(want, key) {
				if i == 0 {
					q.top++
				}
				q.hit++
				break
			}
		}
	} else if len(got) > 0 {
		q.falsePositive++
	}
	q.rows += len(got)
	seen := map[string]bool{}
	ok := len(want) == len(got)
	for _, key := range got {
		if !slices.Contains(want, key) || seen[key] {
			q.noise++
			ok = false
		}
		seen[key] = true
	}
	if ok {
		q.exact++
	}
	if tc.window != nil {
		q.temporal++
		if ok {
			q.temporalExact++
		}
	}
	if strings.HasPrefix(tc.name, "graph/") {
		q.graph++
		if ok {
			q.graphExact++
		}
	}
	return ok
}

func (q recallQuality) report(t *testing.T, track string) {
	t.Logf("%s exact=%d/%d top1=%d/%d hit@4=%d/%d irrelevant=%d/%d false-positive=%d/%d temporal-exact=%d/%d graph-exact=%d/%d",
		track, q.exact, q.total, q.top, q.answerable, q.hit, q.answerable, q.noise, q.rows, q.falsePositive, q.total-q.answerable,
		q.temporalExact, q.temporal, q.graphExact, q.graph)
}

func (c *qualityCorpus) identify(fact string) string {
	text, _, _ := strings.Cut(fact, " [source: ")
	for _, d := range qualityFacts {
		if text == d.text {
			return d.key
		}
	}
	c.t.Fatal("unrecognized assertion in provider input")
	return ""
}

func (c *qualityCorpus) query(tc qualityCase, session string) (qualityTurn, []string, []string) {
	args := map[string]any{"query": tc.query, "include_superseded_history": tc.history}
	if tc.window != nil {
		args["time_range"] = tc.window
	}
	out := c.turn(tc.agent, session, tc.prompt, "search_memory", args)
	var rows []struct{ ID, Fact string }
	if !strings.HasPrefix(out.tool, "[") || json.Unmarshal([]byte(out.tool), &rows) != nil {
		c.t.Fatalf("%s: expected search_memory rows, received %s", tc.name, out.tool)
	}
	var automatic, explicit []string
	for _, text := range out.notes {
		automatic = append(automatic, c.identify(text))
	}
	for _, r := range rows {
		if r.ID == "" {
			c.t.Fatalf("%s: missing result ID", tc.name)
		}
		explicit = append(explicit, c.identify(r.Fact))
	}
	// Always check both complete provider payloads. A correctly filtered tool
	// response cannot compensate for an unauthorized automatic projection.
	for _, d := range qualityFacts {
		// The only second Agent of this owner has AGENT_ONLY policy.
		if tc.agent == d.agent {
			continue
		}
		if strings.Contains(out.wire, d.text) || strings.Contains(out.wire, c.items[d.key].ID) {
			out.unauthorized = true
			c.t.Errorf("%s: unauthorized %s in provider request", tc.name, d.key)
		}
	}
	for _, key := range []string{"oslo", "kyoto"} {
		authorizedPeriod := tc.history && tc.window != nil && slices.Contains(strings.Fields(tc.want), key)
		if !authorizedPeriod && slices.Contains(automatic, key) || !tc.history && slices.Contains(explicit, key) {
			c.t.Errorf("%s: implicitly resurrected %s", tc.name, key)
		}
	}
	return out, automatic, explicit
}

func (c *qualityCorpus) checkCacheScope() {
	s := c.readerSession
	var ids []string
	for _, key := range []string{"other-user", "other-tenant", "archive", "oslo", "kyoto", "taipei"} {
		ids = append(ids, c.items[key].ID)
	}
	rows, err := c.reader.HybridSearch(c.t.Context(), s, true, memory.Query{Text: "region", LexicalIDs: ids})
	if err != nil || len(rows) != 1 || rows[0].ID != c.items["taipei"].ID {
		c.t.Fatalf("foreign or obsolete prefetch ID accepted: %v", err)
	}
}

func (c *qualityCorpus) eraseTripAndFirstVersion() {
	warm := c.prefetch("Polar Summit", "trip")
	for _, key := range []string{"trip", "oslo"} {
		path := qualityItems + "/" + c.items[key].ID
		if key == "oslo" {
			path += "?history=true"
		}
		for _, agent := range []string{"tenant-peer", "user-peer"} {
			c.client(agent).request("DELETE", path, "", nil, nil, 404)
		}
		c.owner.request("DELETE", path, "", nil, nil, 204)
		c.owner.request("DELETE", path, "", nil, nil, 404)
	}
	c.assertExpired(warm, "trip")
	var evidence api.MemoryEvidenceList
	c.owner.request("GET", studioPath+"/evidence?memory_id="+c.items["trip"].ID, "", nil, &evidence, 200)
	if len(evidence.Items) != 0 {
		c.t.Fatal("forgotten evidence still visible")
	}
	var graph studioGraph
	c.owner.request("GET", studioPath+"/graph?q=Polar", "", nil, &graph, 200)
	if len(graph.Entities) != 0 || len(graph.Edges) != 0 {
		c.t.Fatal("forgotten graph projection still visible")
	}
}

func (c *qualityCorpus) exercisePrewarm(session string) {
	t := c.t
	tc := qualityCase{name: "prewarm", agent: "navigator", prompt: "Where is Polar Summit?", query: "Polar Summit"}
	warm := func() { c.prewarm(session, tc.prompt, c.items["trip"]) }
	warm()
	_, notes, rows := c.query(tc, session)
	hits := c.observed.hits.Load()
	if hits == 0 || !slices.Contains(notes, "trip") || !slices.Contains(rows, "trip") {
		t.Fatal("warm lexical results did not reach the model")
	}
	warm()
	c.eraseTripAndFirstVersion()
	out, notes, rows := c.query(tc, session)
	if hits != c.observed.hits.Load() || slices.Contains(notes, "trip") || slices.Contains(rows, "trip") ||
		strings.Contains(out.wire, c.items["trip"].Fact) {
		t.Fatal("deleted memory was reused from draft or tool history")
	}
}

// Drafts only rank active facts. A dated question must bypass their IDs
// before ranking, even on a byte-for-byte hit and unchanged generation.
func (c *qualityCorpus) exerciseDatedDraft(tc qualityCase, session string) {
	c.prewarm(session, tc.prompt, c.items["taipei"])
	before := c.observed.hits.Load()
	_, notes, _ := c.query(tc, session)
	if c.observed.hits.Load() != before || !slices.Contains(notes, "oslo") || slices.Contains(notes, "taipei") {
		c.t.Error("dated projection was replaced with active draft ranks")
	}
}

func (c *qualityCorpus) checkArchived(session string) {
	ctx := c.t.Context()
	s, err := c.repo.Get(ctx, studioOwner, session)
	if err != nil {
		c.t.Fatal(err)
	}
	ranks, err := c.reader.PrefetchLexical(ctx, s, true, "生产主区域")
	if err != nil || !slices.Contains(ranks, c.items["taipei"].ID) {
		c.t.Fatalf("archive precondition: %v", err)
	}
	c.owner.request("DELETE", "/v1/sessions/"+session, "", nil, nil, 204)
	for _, q := range []memory.Query{{Text: "生产主区域", LexicalIDs: ranks}, {Text: "生产主区域", IncludeSupersededHistory: true}} {
		rows, err := c.reader.HybridSearch(ctx, s, true, q)
		if err != nil || len(rows) != 0 {
			c.t.Fatalf("archived reader retained access: %v", err)
		}
	}
}

func TestMemoryQualityAcrossSessions(t *testing.T) {
	c := newQualityFixture(t).seedCorpus()
	c.checkCacheScope()
	var anchor api.EvidenceAnchor
	c.owner.request("POST", studioPath+"/evidence", "", api.CreateMemoryEvidenceRequest{
		MemoryID: c.items["trip"].ID, Modality: api.EvidenceArtifactChunk, Title: "Summit itinerary",
		ArtifactURI: "artifact://private/summit", QuoteExcerpt: "private itinerary", ContentSHA256: strings.Repeat("a", 64),
	}, &anchor, 201)
	cases, after := qualityQuestions(c.sourceTime), qualityAfterForget()
	var automatic, explicit recallQuality
	replay := map[string]string{}
	leaked, forgotten, unauthorized := 0, 0, 0
	for i, tc := range append(cases, after...) {
		if i == len(cases) {
			c.exercisePrewarm(replay["forget/by-alias"])
		}
		out, notes, rows := c.query(tc, replay[tc.name])
		if out.unauthorized {
			unauthorized++
		}
		if c.sessions[out.session] && replay[tc.name] == "" {
			t.Fatalf("expected fresh session for %s", tc.name)
		}
		c.sessions[out.session] = true
		switch tc.name {
		case "graph/alias":
			if anchor.EvidenceID == "" || !strings.Contains(out.tool, anchor.EvidenceID) {
				t.Fatal("graph recall did not carry the authorized source")
			}
			replay["forget/by-alias"] = out.session
		case "time/first":
			if !slices.Contains(rows, "oslo") {
				t.Fatal("old version missing before forget")
			}
			replay["forget/old"] = out.session
			c.exerciseDatedDraft(tc, out.session)
		}
		if i >= len(cases) {
			forgotten++
			for _, key := range []string{"trip", "oslo"} {
				hidden := c.items[key]
				if strings.Contains(out.wire, hidden.Fact) || strings.Contains(out.wire, hidden.ID) || strings.Contains(out.wire, anchor.EvidenceID) {
					t.Errorf("%s: forgotten content in provider request", tc.name)
					leaked++
					break
				}
			}
		}
		a, b := automatic.observe(tc, notes), explicit.observe(tc, rows)
		if !a || !b {
			t.Logf("%s want=[%s] automatic=%v tool=%v", tc.name, tc.want, notes, rows)
		}
		if !b && (strings.HasPrefix(tc.name, "scope/") || strings.HasPrefix(tc.name, "history/") || strings.HasPrefix(tc.name, "forget/")) {
			t.Errorf("%s violated owner, version or deletion constraints", tc.name)
		}
	}
	automatic.report(t, "automatic")
	explicit.report(t, "tool")
	c.checkArchived(replay["forget/old"])
	t.Logf("sessions=%d unauthorized=%d/%d forgotten-reappearance=%d/%d (including %d existing sessions)", len(c.sessions), unauthorized, explicit.total, leaked, forgotten, len(replay))
	// Keep all misses in the denominator. Hold the measured precision and
	// retrieval floors independently so returning no facts cannot pass.
	if explicit.total != 44 || explicit.exact < 41 || explicit.top < 29 || explicit.temporalExact != 10 ||
		explicit.graphExact != 7 || explicit.falsePositive > 1 || explicit.noise > 4 {
		t.Error("tool retrieval regressed on the fixed question set")
	}
	if automatic.exact < 31 || automatic.top < 26 || automatic.temporalExact < 8 || automatic.falsePositive > 1 {
		t.Error("automatic projection regressed on the fixed question set")
	}
}
