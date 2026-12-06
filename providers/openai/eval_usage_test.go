package openai

import (
	"encoding/json"
	"testing"
)

func TestCacheTelemetryDistinguishesUnreportedFromZero(t *testing.T) {
	for _, tc := range []struct {
		name, body   string
		explicitZero bool
		hits         int64
	}{
		{"unreported", `{"usage":{"prompt_tokens":100}}`, false, 0},
		{"zero", `{"usage":{"prompt_tokens":100,"prompt_tokens_details":{"cached_tokens":0}}}`, true, 0},
		{"hit", `{"usage":{"prompt_tokens":100,"prompt_tokens_details":{"cached_tokens":25}}}`, false, 25},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var r wireReply
			if err := json.Unmarshal([]byte(tc.body), &r); err != nil {
				t.Fatal(err)
			}
			u := r.tokenUsage()
			if u.ReportedZeroCacheHits != tc.explicitZero || u.CachedPromptTokens != tc.hits {
				t.Fatalf("unexpected usage receipt %+v", u)
			}
		})
	}
}
