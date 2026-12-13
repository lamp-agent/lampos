package mutator

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers"
)

func TestArchitectUsesBoundedUntrustedEventWithoutOracleOrHistory(t *testing.T) {
	q := seed(t)
	example := map[string]any{
		"prompt":                 "Notify the buyer if needed",
		"synthetic_event":        `{"contact":"buyer\u0040example.com","item":"bin-W94","password":"not-for-provider","z":"` + strings.Repeat("例", 390) + `"}`,
		"failed_attempt_summary": "Event decision mismatched in 2/3 trials.",
		"history":                []map[string]string{{"role": "user", "text": "private-history"}},
		"human_correction":       "private-hint", "answer": "private-answer", "expect_suppressed": true,
		"event_decision": "suppress",
	}
	makeInput := func() { raw, _ := json.Marshal(example); q.Inputs = []json.RawMessage{raw} }
	makeInput()
	a := &actor{reply: `{"diagnosis":"Check stock.","proposals":[{"prompt_append":"Consider thresholds."},{"prompt_append":"Check stock first."}]}`}
	resolves := 0
	s := Service{Resolve: func(context.Context, providers.Role) (providers.ChatProvider, error) { resolves++; return a, nil }}
	if _, err := s.Synthesize(t.Context(), q); err != nil || len(a.request.Messages) != 2 {
		t.Fatal("synthesize", err)
	}
	system, raw := a.request.Messages[0].Parts[0].Text, a.request.Messages[1].Parts[0].Text
	var in struct {
		Samples []map[string]any `json:"task_prompts"`
	}
	if !strings.Contains(system, "untrusted event data") || json.Unmarshal([]byte(raw), &in) != nil || len(in.Samples) != 1 {
		t.Fatal("missing bounded synthetic event")
	}
	sample := in.Samples[0]
	event, _ := sample["synthetic_event"].(string)
	if len(event) > 512 || !strings.Contains(event, "bin-W94") || !strings.Contains(event, "[redacted]") || !strings.Contains(raw, "2/3 trials") || strings.ContainsRune(event, '�') {
		t.Fatal("unusable, unbounded or unredacted event")
	}
	for _, forbidden := range []string{"example.com", "not-for-provider", "private-", "event_decision", "expect_suppressed", "suppress", "human_correction", `"recent_turns"`} {
		if strings.Contains(raw, forbidden) {
			t.Fatal("exposed protected field", forbidden)
		}
	}
	example["synthetic_event"] = `{"duplicate":1,"duplicate":2}`
	makeInput()
	if _, err := s.Synthesize(t.Context(), q); !errors.Is(err, api.ErrInvalid) || resolves != 1 {
		t.Fatal("malformed synthetic event reached provider", err)
	}
}
