package evolution

import (
	"encoding/json"
	"testing"
)

func TestHistoryQueryRequiresBoundedWindow(t *testing.T) {
	const key = "20000000-0000-0000-0000-000000000001"
	for _, q := range []string{"", "history_days=31", "history_days=0", "history_days=01", "history_days=2.5",
		"history_days=1&history_days=1", "before=" + key, "history_days=1&before=", "history_days=1&user_id=another",
		"history_days=30&before=" + key + "&before=" + key, "history_days=1&before=not-an-id"} {
		if _, err := ParseHistoryQuery(q); err == nil {
			t.Fatalf("invalid history query accepted: %s", q)
		}
	}
	for _, q := range []string{"history_days=1", "history_days=30&before=" + key} {
		if _, err := ParseHistoryQuery(q); err != nil {
			t.Fatal(q, err)
		}
	}
}

func TestHistoryProjectionCannotInferMissingObservations(t *testing.T) {
	for _, arm := range []string{
		`{"tokens":0,"p95_ms":5}`, `{"passed":0,"p95_ms":5}`, `{"passed":null,"tokens":0,"p95_ms":5}`,
		`{"passed":0,"tokens":0}`,
	} {
		var value HistoryArm
		if json.Unmarshal([]byte(arm), &value) == nil {
			t.Fatal("missing measurement became zero")
		}
	}
	var value HistoryArm
	if err := json.Unmarshal([]byte(`{"passed":0,"tokens":0,"p95_ms":5}`), &value); err != nil {
		t.Fatal("measured zero rejected", err)
	}
	for _, raw := range []string{
		`{"candidates":[],"business_receipts":{"baseline":{},"candidate":{}}}`,
		`{"candidates":[],"business_receipts":{"baseline":{"pending":1}}}`,
	} {
		var history CampaignHistory
		if json.Unmarshal([]byte(raw), &history) == nil {
			t.Fatal("incomplete ledger became zero counts")
		}
	}
}
