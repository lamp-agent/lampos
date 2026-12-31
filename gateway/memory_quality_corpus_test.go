package gateway

import (
	"encoding/json"
	"slices"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/memory"
)

const qualityItems = studioPath + "/items"

type qualityCorpus struct {
	*memoryQualityFixture
	items         map[string]studioItem
	sessions      map[string]bool
	sourceTime    time.Time
	readerSession harness.Session
}

func (c *qualityCorpus) execOne(query string, args ...any) {
	c.t.Helper()
	r, err := c.db.ExecContext(c.t.Context(), query, args...)
	if err != nil {
		c.t.Fatal(err)
	}
	if n, err := r.RowsAffected(); err != nil || n != 1 {
		c.t.Fatalf("fixture affected %d rows: %v", n, err)
	}
}

func (c *qualityCorpus) save(d qualityFact) studioItem {
	t := c.t
	t.Helper()
	r := c.turn(d.agent, "", "Please remember: "+d.text, "save_memory", map[string]string{"fact": d.text, "scope": d.scope})
	var saved struct{ ID, Scope string }
	if json.Unmarshal([]byte(r.tool), &saved) != nil || saved.ID == "" || saved.Scope != d.scope || c.sessions[r.session] {
		t.Fatalf("invalid save receipt or reused source session for %s", d.key)
	}
	c.sessions[r.session] = true
	var page studioPage
	c.client(d.agent).request("GET", qualityItems, "", nil, &page, 200)
	for _, item := range page.Items {
		if item.ID != saved.ID {
			continue
		}
		if item.Fact != d.text || item.Evidence == nil || item.Evidence.SessionID != r.session ||
			item.Evidence.Start == 0 || item.Evidence.Start != item.Evidence.End || item.Revision == "" {
			t.Fatalf("untraceable save for %s", d.key)
		}
		return item
	}
	t.Fatalf("saved fact missing in Memory Studio: %s", d.key)
	return studioItem{}
}

type qualityWarm struct {
	text       string
	ids        []string
	generation uint64
}

func (c *qualityCorpus) prefetch(text, key string) qualityWarm {
	ctx, s := c.t.Context(), c.readerSession
	ids, err := c.reader.PrefetchLexical(ctx, s, true, text)
	if err != nil || !slices.Contains(ids, c.items[key].ID) {
		c.t.Fatalf("missing lexical candidate %s: %v", key, err)
	}
	gen, err := c.repo.MemoryGeneration(ctx, s)
	if err != nil {
		c.t.Fatal(err)
	}
	return qualityWarm{text, ids, gen}
}

// Force the old IDs through the SQL join even though the generation check
// already invalidated this prefetch. An obsolete result must never reappear.
func (c *qualityCorpus) assertExpired(w qualityWarm, keys ...string) {
	ctx, s := c.t.Context(), c.readerSession
	gen, err := c.repo.MemoryGeneration(ctx, s)
	if err != nil || gen <= w.generation {
		c.t.Fatalf("stale generation after edit: %v", err)
	}
	warm, err := c.reader.HybridSearch(ctx, s, true, memory.Query{Text: w.text, LexicalIDs: w.ids})
	if err != nil {
		c.t.Fatal(err)
	}
	fresh, err := c.reader.PrefetchLexical(ctx, s, true, w.text)
	if err != nil {
		c.t.Fatal(err)
	}
	for _, key := range keys {
		hidden := c.items[key]
		if slices.Contains(fresh, hidden.ID) {
			c.t.Fatalf("fresh prefetch retained %s", key)
		}
		for _, m := range warm {
			if m.ID == hidden.ID || m.Fact == hidden.Fact {
				c.t.Fatalf("stale prefetch resurfaced %s", key)
			}
		}
	}
}

func (c *qualityCorpus) correct(d qualityFact) studioItem {
	old := c.items[d.replaces]
	warm := c.prefetch("生产主区域", d.replaces)
	path := qualityItems + "/" + old.ID + "/correct"
	req := api.MemoryCorrection{ExpectedRevision: old.Revision, Fact: d.text}
	var next, retry studioItem
	c.owner.request("POST", path, "", req, &next, 200)
	c.owner.request("POST", path, "", req, &retry, 200)
	if next.ID == "" || next.ID == old.ID || retry.ID != next.ID || next.Scope != old.Scope ||
		next.AgentID != old.AgentID || next.Fact != d.text || next.Evidence != nil || next.Revision == "" {
		c.t.Fatalf("unexpected correction of %s", d.replaces)
	}
	req.Fact = "Another proposed replacement"
	c.owner.request("POST", path, "", req, nil, 409)
	c.assertExpired(warm, d.replaces)
	c.execOne(`UPDATE memories SET superseded_at=$2 WHERE id=$1 AND superseded_by_id=$3 AND superseded_at IS NOT NULL`,
		old.ID, qualityDate(d.date), next.ID)
	return next
}

// Keep canonical messages and receipts in real time. Only the synthetic facts'
// clocks are moved to 2025. Evidence windows use the committed event's timestamp.
func (f *memoryQualityFixture) seedCorpus() *qualityCorpus {
	c := &qualityCorpus{memoryQualityFixture: f, items: map[string]studioItem{}, sessions: map[string]bool{}}
	ctx := f.t.Context()
	for _, d := range qualityFacts {
		var item studioItem
		if d.replaces == "" {
			item = c.save(d)
		} else {
			item = c.correct(d)
		}
		if item.Scope != d.scope || item.Scope == harness.AgentScoped && item.AgentID != d.agent {
			f.t.Fatalf("wrong scope for %s", d.key)
		}
		c.items[d.key] = item
		c.execOne(`UPDATE memories SET valid_from=$2,created_at=$2 WHERE id=$1`, item.ID, qualityDate(d.date))
		if d.key == "oslo" {
			s, err := c.repo.Get(ctx, studioOwner, item.Evidence.SessionID)
			if err != nil {
				f.t.Fatal(err)
			}
			c.readerSession = s
			err = f.db.QueryRowContext(ctx, `SELECT created_at FROM session_events WHERE session_id=$1 AND seq_no=$2`,
				s.ID, item.Evidence.Start).Scan(&c.sourceTime)
			if err != nil {
				f.t.Fatal(err)
			}
		}
	}
	// Graph extraction is an explicit fixture. Retrieval uses real aliases,
	// source-memory links, owner checks and graph propagation.
	for _, e := range []struct{ key, person, kind, alias, also, target, relation string }{
		{"ming", "Wang Ming", "PERSON", "明哥", "老王", "Aurora", "approves"},
		{"lei", "Wang Lei", "PERSON", "雷哥", "老王", "Beacon", "approves"},
		{"trip", "Polar Summit", "EVENT", "冰原之约", "北极峰会", "Reykjavík", "location"},
	} {
		c.execOne(`WITH src AS (SELECT * FROM memories WHERE id=$1),
 a AS (INSERT INTO memory_entities(dot_id,scope,canonical_name,entity_type,normalized_name,normalized_aliases)
 SELECT dot_id,scope,$2,$3,lower($2),ARRAY[$4::text,$5::text] FROM src RETURNING id),
 b AS (INSERT INTO memory_entities(dot_id,scope,canonical_name,entity_type,normalized_name)
 SELECT dot_id,scope,$6,'OBJECT',lower($6) FROM src RETURNING id)
 INSERT INTO memory_edges(dot_id,scope,source_entity_id,target_entity_id,relation,fact,source_memory_id,source_session_id,valid_from,ingested_at)
 SELECT dot_id,scope,a.id,b.id,$7,content,src.id,source_session_id,valid_from,created_at FROM src,a,b`,
			c.items[e.key].ID, e.person, e.kind, e.alias, e.also, e.target, e.relation)
	}
	for _, alias := range []string{"明哥", "雷哥", "老王", "冰原之约"} {
		ids, err := f.reader.PrefetchLexical(ctx, c.readerSession, true, alias)
		if err != nil || len(ids) != 0 {
			f.t.Fatalf("graph control %s also matched lexically: %v", alias, err)
		}
	}
	return c
}
