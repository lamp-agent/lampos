package contracts

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/harness"
)

func TestDecisionReplayAcrossStoreSplit(t *testing.T) {
	// Stored receipts precede the package split. Both sources use the same JSON
	// but only an external decision includes the provenance prefix in its hash.
	const wire = `{"interaction_id":"127ab7c0-c87b-4a30-8441-3c08b765d701","call_id":"call","decision":"REJECT"}`
	var d InteractionDecision
	if err := json.Unmarshal([]byte(wire), &d); err != nil {
		t.Fatal(err)
	}
	external := BindDecisionSource(harness.WithUntrustedInterop(t.Context()), d)
	for _, tc := range []struct {
		decision InteractionDecision
		receipt  string
	}{
		{d, `{"request_hash":"8f42c6e684da25d406382e4ef5b132d38bb2e5107d26a012b1b96c52aa531e41"}`},
		{external, `{"request_hash":"e9fc8f2bb9836b69ec6d4b97692fed91f3a52e971bbf6d1d5b5be2b372d80324"}`},
	} {
		if got, err := json.Marshal(tc.decision); err != nil || string(got) != wire {
			t.Fatalf("decision JSON %s, %v", got, err)
		}
		if err := CompareDecision([]byte(tc.receipt), tc.decision); err != nil {
			t.Fatalf("replay rejected: %v", err)
		}
	}
}

func TestExecutionMetadataStaysPrivate(t *testing.T) {
	run := Run{BoundAgentID: "private", Delegated: true, DispatchLimit: 5, CostAnomalyClaimed: true}
	for _, v := range []any{run, IngressReceipt{}, SwarmRequest{parentVersion: 7}} {
		data, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		for _, key := range []string{"BoundAgentID", "Delegated", "DispatchLimit", "CostAnomalyClaimed", "Event", "ParentVersion"} {
			if strings.Contains(string(data), `"`+key+`":`) {
				t.Errorf("%T serialized %q", v, key)
			}
		}
	}
}

func TestTaskJournalEventTypesAreIsolated(t *testing.T) {
	for _, q := range []TaskJournalQuery{{}, {Resources: true}, {History: true}} {
		kinds := q.EventTypes()
		kinds[0] = "private"
		if q.EventTypes()[0] == "private" {
			t.Fatal("caller mutated the shared journal allowlist")
		}
	}
}
