package store

import (
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/redis/go-redis/v9"
)

type ingressBackend interface {
	ExternalIngress
	Repository
	RunStore
}

func TestExternalIMInboxAndRunAdmission(t *testing.T) {
	mem := NewMemory()
	t.Run("memory", func(t *testing.T) { exerciseExternalIM(t, mem, mem) })
	t.Run("postgres", func(t *testing.T) {
		a, b := isolatedDispatchPools(t)
		_, err := a.db.Exec(`INSERT INTO tenant_apps(id,name,api_key_hash,allowed_agent_ids,status) VALUES('im','IM',decode(repeat('ac',32),'hex'),'["dot-default"]','ACTIVE'),('another','Another',decode(repeat('bc',32),'hex'),'["dot-default"]','ACTIVE')`)
		if err != nil {
			t.Fatal(err)
		}
		exerciseExternalIM(t, a, b)
		var sessions, runs, receipts int
		err = a.db.QueryRow(`SELECT (SELECT count(*) FROM sessions WHERE app_id='im'),
			(SELECT count(*) FROM agent_runs WHERE trigger_external_message_id IS NOT NULL),(SELECT count(*) FROM external_message_receipts)`).Scan(&sessions, &runs, &receipts)
		if err != nil || sessions != 1 || runs != 3 || receipts != 6 {
			t.Fatalf("sessions=%d runs=%d receipts=%d err=%v", sessions, runs, receipts, err)
		}
		q := ExternalMessage{Owner: api.Scope{TenantID: "app.im", UserID: "customer"}, AppID: "im", AgentID: api.DefaultAgentID, ExternalSessionKey: "rollback-room", ExternalMessageID: "rollback", UpsertSession: true, Text: "transaction test", Participant: api.Participant{ActorID: "a", DisplayName: "A", ActorType: "HUMAN"}}
		// Simulate a late failure, after event, head, queue and run inserts.
		if _, err := a.db.Exec(`ALTER TABLE external_message_receipts ADD CONSTRAINT test_failure CHECK(external_message_id <> 'rollback')`); err != nil {
			t.Fatal(err)
		}
		if _, err := a.Ingress(t.Context(), q); !errors.Is(err, api.ErrInvalid) {
			t.Fatal("expected receipt insert to fail", err)
		}
		var partial bool
		err = b.db.QueryRow(`SELECT EXISTS(SELECT FROM sessions WHERE external_session_key='rollback-room')
			OR EXISTS(SELECT FROM session_events WHERE external_message_id='rollback')
			OR EXISTS(SELECT FROM agent_runs WHERE trigger_external_message_id='rollback')`).Scan(&partial)
		if err != nil || partial {
			t.Fatal("partial ingress", partial, err)
		}
		if _, err := a.db.Exec("ALTER TABLE external_message_receipts DROP CONSTRAINT test_failure"); err != nil {
			t.Fatal(err)
		}
		if rec, err := b.Ingress(t.Context(), q); err != nil || rec.Duplicate || rec.Seq != 1 || rec.RunID == "" {
			t.Fatal("retry after rollback", rec, err)
		}
		t.Run("valkey_passive_window", func(t *testing.T) {
			addr := os.Getenv("LAMP_TEST_VALKEY_ADDR")
			if addr == "" {
				t.Skip("set LAMP_TEST_VALKEY_ADDR to run the external-room write-through test")
			}
			ctx := t.Context()
			client := redis.NewClient(&redis.Options{Addr: addr})
			defer client.Close()
			cache := NewRedisCache(client)
			cached, err := NewCached(a, cache, CacheOptions{TTL: time.Minute})
			if err != nil {
				t.Fatal(err)
			}
			q.ExternalSessionKey = newID()
			q.DeliveryMode = IngestOnly
			var sid string
			for _, id := range []string{"first", "second"} {
				q.ExternalMessageID = id
				q.Participant.ActorID = id
				receipt, err := cached.Ingress(ctx, q)
				if err != nil || receipt.RunID != "" || receipt.Duplicate {
					t.Fatal("passive ingress", receipt, err)
				}
				sid = receipt.SessionID
			}
			key := cacheKey(q.Owner, sid)
			w, hit, err := cache.Load(ctx, key, 2, 0)
			if err != nil || !hit || len(w.Events) != 2 || w.Events[1].Participant == nil || w.Events[1].Participant.ActorID != "second" || w.Events[1].ExternalMessageID != "second" {
				t.Fatal("attributed committed hot window", w, hit, err)
			}
			if ttl, err := client.TTL(ctx, key).Result(); err != nil || ttl <= 0 || ttl > time.Minute {
				t.Fatal("hot window TTL", ttl, err)
			}
		})
	})
}

func TestExternalIMPublishedRevisionAndCrossAgentReplies(t *testing.T) {
	for _, backend := range []string{"memory", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			var db ingressBackend
			var catalog registry.Store
			if backend == "memory" {
				m := NewMemory()
				db, catalog = m, m.AgentRegistry()
			} else {
				p, _ := isolatedDispatchPools(t)
				if _, err := p.db.Exec(`INSERT INTO tenant_apps(id,name,api_key_hash,allowed_agent_ids,status)
					VALUES('im','IM',decode(repeat('ac',32),'hex'),'["dot-default","im-peer"]','ACTIVE'),('other','Other',decode(repeat('cb',32),'hex'),'["dot-default","im-peer"]','ACTIVE')`); err != nil {
					t.Fatal(err)
				}
				db, catalog = p, p.AgentRegistry()
			}
			ctx := t.Context()
			q := ExternalMessage{Owner: api.Scope{TenantID: "app.im", UserID: "room-owner"}, AppID: "im", AgentID: api.DefaultAgentID, ExternalSessionKey: "room", ExternalMessageID: "initial", Topology: "GROUP", UpsertSession: true, DeliveryMode: IngestOnly, Text: "Hello", Participant: api.Participant{ActorID: "me", DisplayName: "Me", ActorType: "HUMAN"}}
			source, err := db.Ingress(ctx, q)
			if err != nil {
				t.Fatal(err)
			}
			room, err := db.Get(ctx, q.Owner, source.SessionID)
			if err != nil {
				t.Fatal(err)
			}
			id := newID()
			out := harness.SessionEvent{ID: id, ExternalMessageID: contracts.PlatformEventPrefix + id, Owner: q.Owner, DotID: room.DotID, SessionID: room.ID, Role: api.Assistant, Modality: api.Text, Text: "Two hops", BotHopCount: 2, Participant: &api.Participant{ActorID: room.AgentID, DisplayName: "Bot", ActorType: "AGENT"}}
			if _, err := db.AppendEvent(ctx, out, source.Seq); err != nil {
				t.Fatal(err)
			}
			q.AgentID = "im-peer"
			if _, err := catalog.Create(ctx, q.Owner, registry.Definition{ID: q.AgentID, Visibility: registry.Private, Archetype: registry.TaskSpecialist}, registry.Version{SystemPrompt: "v1"}); err != nil {
				t.Fatal(err)
			}
			q.ExternalMessageID = "v1-request"
			q.DeliveryMode = TriggerRun
			q.ExpectedVersion, q.EffectiveVersion = 1, 1
			first, err := db.Ingress(ctx, q)
			if err != nil || first.RunID == "" {
				t.Fatal(first, err)
			}
			if _, err := catalog.Publish(ctx, q.Owner, q.AgentID, registry.Version{SystemPrompt: "v2"}, 1); err != nil {
				t.Fatal(err)
			}
			q.EffectiveVersion = 2
			known, found, err := db.LookupIngressReceipt(ctx, q)
			replay, replayErr := db.Ingress(ctx, q)
			if !found || !known.Duplicate || !replay.Duplicate || known.RunID != first.RunID || replay.RunID != first.RunID || err != nil || replayErr != nil {
				t.Fatal(known, replay, err, replayErr)
			}
			changed := q
			changed.ExpectedVersion = 2
			if _, err = db.Ingress(ctx, changed); !errors.Is(err, api.ErrConflict) {
				t.Fatal("changed explicit revision", err)
			}
			changed = q
			changed.Text = "replace previous request"
			if _, _, err = db.LookupIngressReceipt(ctx, changed); !errors.Is(err, api.ErrConflict) {
				t.Fatal("changed original content", err)
			}
			q.ExternalMessageID = "new"
			if _, err = db.Ingress(ctx, q); !errors.Is(err, api.ErrConflict) {
				t.Fatal("new execution at stale version", err)
			}
			q.ExpectedVersion = 2
			q.Participant = api.Participant{ActorID: "bot", DisplayName: "Bot", ActorType: "AGENT", ReplyToExternalMessageID: out.ExternalMessageID}
			q.BotHopCount = 1
			capped, err := db.Ingress(ctx, q)
			if err != nil || capped.SessionID == source.SessionID || capped.RunID != "" || capped.DeliveryMode != IngestOnly {
				t.Fatal("cross-agent hop inherited", capped, err)
			}
			q.ExternalSessionKey = "different"
			if r, err := db.Ingress(ctx, q); err != nil || r.RunID == "" {
				t.Fatal("outside business room", r, err)
			}
			q.ExternalSessionKey = "room"
			q.AppID = "other"
			q.AgentID = api.DefaultAgentID
			q.ExpectedVersion, q.EffectiveVersion = 0, 0
			if r, err := db.Ingress(ctx, q); err != nil || r.RunID == "" {
				t.Fatal("outside app", r, err)
			}
			// A given room key has a single owner per agent. A different owner
			// may control another agent's mapping without reading the first.
			q.ExternalSessionKey = "owner-separation"
			q.AppID = "im"
			q.AgentID = "im-peer"
			q.Participant.ActorType = "HUMAN"
			src, err := db.Ingress(ctx, q)
			if err != nil {
				t.Fatal(err)
			}
			s, err := db.Get(ctx, q.Owner, src.SessionID)
			if err != nil {
				t.Fatal(err)
			}
			out.ID = newID()
			out.ExternalMessageID, out.SessionID = contracts.PlatformEventPrefix+out.ID, s.ID
			if _, err := db.AppendEvent(ctx, out, src.Seq); err != nil {
				t.Fatal(err)
			}
			q.Owner.UserID = "other-owner"
			q.AgentID = api.DefaultAgentID
			q.Participant.ActorType = "AGENT"
			q.Participant.ReplyToExternalMessageID = out.ExternalMessageID
			if r, err := db.Ingress(ctx, q); err != nil || r.RunID == "" {
				t.Fatal("outside owner", r, err)
			}
		})
	}
}

func exerciseExternalIM(t *testing.T, a, b ingressBackend) {
	t.Helper()
	ctx := t.Context()
	q := ExternalMessage{Owner: api.Scope{TenantID: "im-app", UserID: "owner"}, AppID: "im", AgentID: api.DefaultAgentID,
		ExternalSessionKey: "room/room-1", ExternalMessageID: "1", Topology: "GROUP", UpsertSession: true, Text: "Question for the room",
		Participant: api.Participant{ActorID: "member-1", DisplayName: "Jordan", ActorType: "HUMAN"}}
	type result struct {
		rec IngressReceipt
		err error
	}
	results := make(chan result, 12)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			r := a
			if i%2 == 1 {
				r = b
			}
			rc, err := r.Ingress(ctx, q)
			results <- result{rc, err}
		}()
	}
	close(start)
	wg.Wait()
	close(results)
	var first IngressReceipt
	fresh := 0
	for x := range results {
		if x.err != nil {
			t.Fatal(x.err)
		}
		if !x.rec.Duplicate {
			fresh++
		}
		if first.SessionID == "" {
			first = x.rec
		}
		if first.EventID != x.rec.EventID || first.RunID != x.rec.RunID || first.SessionID != x.rec.SessionID || x.rec.Seq != 1 {
			t.Fatalf("distinct ingress receipts: %+v %+v", first, x.rec)
		}
	}
	if fresh != 1 || first.RunID == "" {
		t.Fatalf("accepted=%d %+v", fresh, first)
	}
	wrongRevision := q
	wrongRevision.ExpectedVersion = 99
	if _, _, err := a.LookupIngressReceipt(ctx, wrongRevision); !errors.Is(err, api.ErrConflict) {
		t.Fatal("lookup accepted stale revision", err)
	}
	if _, err := b.Ingress(ctx, wrongRevision); !errors.Is(err, api.ErrConflict) {
		t.Fatal("ingress accepted stale revision", err)
	}
	lookup, found, err := a.LookupIngressReceipt(ctx, q)
	if err != nil || !found || !lookup.Duplicate || lookup.RunID != first.RunID {
		t.Fatal("read-only receipt lookup", lookup, found, err)
	}
	q.Images = []api.Attachment{}
	if _, found, err := a.LookupIngressReceipt(ctx, q); err != nil || !found {
		t.Fatal("equivalent empty attachment array", found, err)
	}
	r, err := b.GetRun(ctx, q.Owner, first.RunID)
	if err != nil || r.OriginEventSeq != 1 || r.TriggerExternalMessageID != "1" {
		t.Fatal(r, err)
	}
	s, err := b.Get(ctx, q.Owner, first.SessionID)
	if err != nil || s.ExternalSessionKey != q.ExternalSessionKey || s.Topology != "GROUP" || s.AppID != "im" {
		t.Fatal(s, err)
	}
	edit := q
	edit.Text = "other"
	if _, err = b.Ingress(ctx, edit); !errors.Is(err, api.ErrConflict) {
		t.Fatal(err)
	}
	other := q
	other.Owner.UserID = "foreign"
	if _, found, err := b.LookupIngressReceipt(ctx, other); err != nil || found {
		t.Fatal("foreign receipt", found, err)
	}
	if _, err = b.Ingress(ctx, other); !errors.Is(err, ErrNotFound) {
		t.Fatal("foreign mapping", err)
	}
	other = q
	other.AppID = "another"
	other.ExternalSessionKey = ""
	other.SessionID = s.ID
	other.UpsertSession = false
	if _, err = b.Ingress(ctx, other); !errors.Is(err, ErrNotFound) {
		t.Fatal("cross-app session", err)
	}
	// Resume a known external room by platform ID. Each request leaves the
	// same room with a canonical event, including passive and capped actors.
	q.UpsertSession = false
	q.ExternalSessionKey = ""
	q.SessionID = s.ID
	q.Participant = api.Participant{ActorID: "bot", DisplayName: "Worker", ActorType: "AGENT"}
	q.ExternalMessageID = "2"
	if rec, err := a.Ingress(ctx, q); err != nil || rec.RunID != "" || rec.DeliveryMode != IngestOnly {
		t.Fatal("unknown lineage", rec, err)
	}
	q.ExternalMessageID = "3"
	q.Participant.ReplyToExternalMessageID = "1"
	if rec, err := a.Ingress(ctx, q); err != nil || rec.RunID == "" {
		t.Fatal("first bot hop", rec, err)
	}
	q.ExternalMessageID = "4"
	q.Participant.ReplyToExternalMessageID = "3"
	next, err := a.Ingress(ctx, q)
	if err != nil || next.RunID == "" {
		t.Fatal("second bot hop", next, err)
	}
	if run, err := b.GetRun(ctx, q.Owner, next.RunID); err != nil || run.BotHopCount != 2 {
		t.Fatalf("run telemetry lost the server-derived bot hop count: %d, %v", run.BotHopCount, err)
	}
	q.ExternalMessageID = "5"
	q.Participant.ReplyToExternalMessageID = "4"
	if rec, err := b.Ingress(ctx, q); err != nil || rec.RunID != "" {
		t.Fatal("hop limit", rec, err)
	}
	q.DeliveryMode = IngestOnly
	q.ExternalMessageID = "6"
	if rec, err := b.Ingress(ctx, q); err != nil || rec.RunID != "" || rec.Seq != 6 {
		t.Fatal("explicit passive", rec, err)
	}
	hist, err := a.History(ctx, q.Owner, s.ID, 0, 20)
	if err != nil || len(hist) != 6 || hist[4].BotHopCount != 3 || hist[4].Role != api.User || hist[4].Participant.ActorID != "bot" {
		t.Fatal("canonical attribution", hist, err)
	}
	bad := "edit accepted original"
	if _, err = b.EditQueue(ctx, q.Owner, s.ID, next.RunID, QueuePatch{Text: &bad}); !errors.Is(err, api.ErrConflict) {
		t.Fatal("edited canonical origin", err)
	}
	owned, err := a.ClaimRun(ctx, "test", time.Minute)
	if err != nil || owned == nil || owned.ID != first.RunID || owned.OriginEventSeq != 1 {
		t.Fatal(owned, err)
	}
	if _, err = b.PromoteQueue(ctx, q.Owner, s.ID, next.RunID); !errors.Is(err, api.ErrConflict) {
		t.Fatal("cloned external origin", err)
	}
}
