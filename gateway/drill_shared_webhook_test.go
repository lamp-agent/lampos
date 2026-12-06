package gateway

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/outbox"
	"github.com/lamp-agent/lampos/api/ownerkeys"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/resilience"
	"github.com/redis/go-redis/v9"
)

func TestSharedDrillBusinessCallbackSurvivesReplicaChange(t *testing.T) {
	addr := os.Getenv("LAMP_TEST_VALKEY_ADDR")
	if addr == "" {
		t.Skip("set LAMP_TEST_VALKEY_ADDR")
	}
	cache := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { cache.Close() })
	appID := fmt.Sprintf("drill_shop_%d", time.Now().UnixNano())
	owner := api.Scope{TenantID: "app." + appID, UserID: "drill_visitor"}
	comp, err := traffic.ForOwner(owner.TenantID, owner.UserID)
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := traffic.WithContext(t.Context(), comp)
	if err != nil {
		t.Fatal(err)
	}
	key := ownerkeys.CachePrefix(owner) + "public-drill:v1"
	t.Cleanup(func() { cache.Del(t.Context(), key, key+":active", key+":writer") })
	submit := func(f drillIngressFixture) store.IngressReceipt {
		t.Helper()
		f.service.drills.cache = cache
		token, err := f.live.MintAppService(appID, owner.UserID, owner.UserID, "HUMAN")
		if err != nil {
			t.Fatal(err)
		}
		grant, err := f.issuer.MintChaosToken(identity.ChaosGrant{Compartment: comp}, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		h := http.Header{"Authorization": {"Bearer " + token}, resilience.ChaosTokenHeader: {grant}}
		const msg = `{"text":"shared business fixture","external_message_id":"test-order","external_session_key":"test-room","upsert_session":true,"topology":"GROUP"}`
		status, data, err := f.call("POST", agentAPIPrefix+"/agents/"+api.DefaultAgentID+"/messages", msg, h)
		var rec store.IngressReceipt
		if err != nil || status != 202 || json.Unmarshal([]byte(data), &rec) != nil || rec.RunID == "" {
			t.Fatalf("submit returned %d %s, %v", status, data, err)
		}
		return rec
	}
	first := submit(newDrillIngressFixture(t, time.Minute))
	receipt := func() wire.Event {
		t.Helper()
		deadline := time.Now().Add(4 * time.Second)
		for {
			checkpoint, err := cache.HGet(ctx, key, "checkpoint").Bytes()
			if err != nil {
				t.Fatal(err)
			}
			db, err := store.OpenDrillCheckpoint(ctx, comp, checkpoint)
			if err != nil {
				t.Fatal(err)
			}
			run, err := db.GetRun(ctx, owner, first.RunID)
			if err != nil {
				t.Fatal(err)
			}
			if run.Status == store.RunCompleted {
				events, err := db.DrillWebhooks(ctx, owner, first.SessionID)
				if err != nil || len(events) != 1 {
					t.Fatalf("completed run and callback were not published together: %d receipts, %v", len(events), err)
				}
				if _, err := db.DrillWebhooks(t.Context(), owner, first.SessionID); !errors.Is(err, api.ErrForbidden) {
					t.Fatalf("unbound callback inspection: %v", err)
				}
				e := events[0]
				if e.ID == "" || e.Type != "run.completed" || e.RunID != run.ID || e.SessionID != first.SessionID ||
					e.AppID != appID || e.AgentID != api.DefaultAgentID || e.DrillID != comp.DrillID || e.TrafficClass != traffic.DrillShadow ||
					e.ExternalSessionKey != "test-room" || e.TriggerExternalMessageID != "test-order" || !json.Valid(e.Payload) {
					t.Fatal("callback lost its original provenance")
				}
				return e
			}
			if !time.Now().Before(deadline) {
				t.Fatalf("business run remained %s", run.Status)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	original := receipt()
	retry := submit(newDrillIngressFixture(t, time.Minute))
	if !retry.Duplicate || retry.RunID != first.RunID {
		t.Fatal("replica admitted duplicate business work")
	}
	if current := receipt(); current.ID != original.ID || string(current.Payload) != string(original.Payload) {
		t.Fatal("replica changed the committed callback")
	}
}
