package gateway

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/memory"
)

// Compare locators with the serialized final request and with the public
// answer, not the first step's candidates or the tool's proposed arguments.
func TestMemoryUsesSignedHTTP(t *testing.T) {
	c := &qualityCorpus{memoryQualityFixture: newQualityFixture(t)}
	const fact = "Hummingbird renews in Valencia."
	const prompt = "Where does Hummingbird renew?"
	var item studioItem
	c.owner.request("POST", qualityItems, "", studioItemInput{Kind: harness.MemorySemantic, Fact: fact, Scope: harness.UserGlobal, Salience: 8}, &item, 201)
	path := qualityItems + "/" + item.ID
	uses := path + "/uses"
	for _, peer := range []string{"tenant-peer", "user-peer"} {
		c.client(peer).request("GET", uses+"?history=true", "", nil, nil, 404)
	}
	for _, q := range []string{"?history=1", "?history=true&history=false", "?session=other"} {
		c.owner.request("GET", uses+q, "", nil, nil, 400)
	}
	type match struct {
		turn qualityTurn
		via  string
	}
	check := func(uri string, want ...match) {
		t.Helper()
		var raw json.RawMessage
		c.owner.request("GET", uri, "", nil, &raw, 200)
		var got api.MemoryUses
		if err := json.Unmarshal(raw, &got); err != nil || got.Items == nil || len(got.Items) != len(want) || got.RecentRunLimit != memory.RecentRunLimit {
			t.Fatalf("wanted %d recorded answers, got %s (decode %v)", len(want), raw, err)
		}
		for _, secret := range []string{fact, prompt, item.ID, item.Revision, "Checked.", "lamp_memory_uses", "lamp_feedback_run_id"} {
			if secret != "" && strings.Contains(string(raw), secret) {
				t.Fatal("a locator included private data")
			}
		}
		for i, w := range want {
			u := got.Items[i]
			if u.RunID != w.turn.run || u.SessionID != w.turn.session || u.AgentID != "navigator" || u.Via != w.via || u.AnswerSeq == 0 || u.AnsweredAt.IsZero() {
				t.Fatalf("wrong locator at %d: %+v, expected via %s", i, u, w.via)
			}
			c.owner.request("GET", "/v1/sessions/"+u.SessionID+"/events", "", nil, &raw, 200)
			if strings.Contains(string(raw), "lamp_memory_uses") || strings.Contains(string(raw), item.Revision) || strings.Contains(string(raw), fact) {
				t.Fatal("private answer receipt leaked through history")
			}
			var events []eventInfo
			if err := json.Unmarshal(raw, &events); err != nil || len(events) == 0 {
				t.Fatal("missing public history")
			}
			answer := events[len(events)-1]
			if answer.Seq != u.AnswerSeq || answer.Text != "Checked." || answer.Role != api.Assistant || answer.RunID != u.RunID {
				t.Fatalf("locator did not resolve to the right public answer in %s", u.SessionID)
			}
		}
	}
	turn := func(question, query, via string) match {
		t.Helper()
		r := c.turn("navigator", "", question, "search_memory", map[string]string{"query": query})
		c.model.mu.Lock()
		final := c.model.requests[1]
		c.model.mu.Unlock()
		var injected, found bool
		for _, msg := range final.Messages {
			if !strings.Contains(string(msg.Content), fact) {
				continue
			}
			injected = injected || msg.Role == "system"
			found = found || (msg.Role == "tool" && strings.Contains(string(msg.Content), item.ID))
		}
		if injected != (via == api.MemoryViaAutomatic || via == api.MemoryViaBoth) || found != (via == api.MemoryViaSearch || via == api.MemoryViaBoth) {
			t.Fatalf("fixture wanted %q, actual final request automatic=%t search=%t", via, injected, found)
		}
		if strings.Contains(r.wire, "ProjectionTag") || strings.Contains(r.wire, item.Revision) {
			t.Fatal("private provenance left the runtime")
		}
		return match{r, via}
	}
	check(uses)
	both := turn(prompt, "Hummingbird", api.MemoryViaBoth)
	assertPrivate := func() {
		t.Helper()
		var wire json.RawMessage
		c.owner.request("GET", "/v1/sessions/"+both.turn.session+"/events", "", nil, &wire, 200)
		if strings.Contains(string(wire), fact) || !strings.Contains(string(wire), "search_memory") || !strings.Contains(string(wire), "PRIVATE_MEMORY") {
			t.Fatal("public history must retain tool identity without memory content")
		}
		events, err := c.repo.ListRunEvents(t.Context(), studioOwner, both.turn.session, 0, 100)
		if err != nil {
			t.Fatal(err)
		}
		completed := 0
		for _, e := range events {
			if strings.Contains(string(e.Data), fact) {
				t.Fatalf("memory exposed through stream %s", e.Type)
			}
			if e.Type == "tool.result" && strings.Contains(string(e.Data), "PRIVATE_MEMORY") {
				completed++
			}
		}
		if completed != 1 {
			t.Fatalf("got %d private completions", completed)
		}
	}
	assertPrivate()
	check(uses, both)
	c.prewarm(both.turn.session, prompt, item)
	check(uses, both)
	automatic := turn(prompt, "Xylophone", api.MemoryViaAutomatic)
	search := turn("Check my saved details.", "Hummingbird", api.MemoryViaSearch)
	turn("Check my saved details.", "Xylophone", "")
	check(uses, search, automatic, both)
	c.execOne("UPDATE user_agent_bindings SET enabled=false WHERE agent_id='navigator'")
	check(uses)
	c.execOne("UPDATE user_agent_bindings SET enabled=true WHERE agent_id='navigator'")
	check(uses, search, automatic, both)
	c.owner.request("DELETE", "/v1/sessions/"+automatic.turn.session, "", nil, nil, 204)
	check(uses, search, both)
	if _, err := c.repo.RewindSession(t.Context(), studioOwner, search.turn.session, 1); err != nil {
		t.Fatal(err)
	}
	check(uses, both)
	var next studioItem
	c.owner.request("POST", path+"/correct", "", api.MemoryCorrection{ExpectedRevision: item.Revision, Fact: "Hummingbird renews in Lisbon."}, &next, 200)
	c.owner.request("GET", uses, "", nil, nil, 404)
	check(uses+"?history=true", both)
	check(qualityItems + "/" + next.ID + "/uses")
	c.owner.request("DELETE", path+"?history=true", "", nil, nil, 204)
	assertPrivate()
	c.owner.request("GET", uses+"?history=true", "", nil, nil, 404)
	c.owner.request("GET", uses, "", nil, nil, 404)
	check(qualityItems + "/" + next.ID + "/uses")
}
