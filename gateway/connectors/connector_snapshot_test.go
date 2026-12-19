package connectors

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api/pulse"
)

func TestConnectorPulseProjection(t *testing.T) {
	grant := snapshotGrant{Snapshot: pulse.Snapshot{Kind: pulse.SnapshotCalendar}}
	raw := fmt.Sprintf(`{"items":[{"summary":%q,"start":{"date":"2026-10-01"},"end":{"date":"2026-10-02"},"description":"drop-me"}],"nextPageToken":"drop-me"}`, strings.Repeat("日", 126))
	out, err := grant.project(json.RawMessage(raw))
	if err != nil || strings.Contains(string(out), "drop-me") || strings.Count(string(out), "日") != 120 || !strings.Contains(string(out), `"more_available":true`) {
		t.Fatalf("invalid calendar projection %v", err)
	}
	for _, malformed := range []string{`{}`, `{"items":[{"start":{"date":"tomorrow"}}]}`, `{"items":[{"start":{"date":"2026-10-02"},"end":{"date":"2026-10-01"}}]}`} {
		if _, err := grant.project(json.RawMessage(malformed)); err == nil {
			t.Fatal("malformed calendar accepted")
		}
	}
	grant.Kind = pulse.SnapshotGmail
	for _, malformed := range []string{`{}`, `{"messagesUnread":-1,"threadsUnread":1}`, `{"messagesUnread":3,"threadsUnread":"2"}`} {
		if _, err := grant.project(json.RawMessage(malformed)); err == nil {
			t.Fatal("malformed label counts accepted")
		}
	}
}
