package gemini

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers/internal/model"
)

func TestGeminiRestoresExactPartBoundariesUntilCredentialChange(t *testing.T) {
	const ordered = `[{"text":"first","thoughtSignature":"sig-A"},{"text":""},{"text":"second","thoughtSignature":"sig-B"},{"functionCall":{"name":"lookup","args":{}},"thoughtSignature":"sig-C"},{"functionCall":{"name":"lookup","args":{}}}]`
	inputs := make(chan generateRequest, 3)
	c := fixtureClient(t, func(w http.ResponseWriter, r *http.Request) {
		var input generateRequest
		if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
			t.Error(err)
			return
		}
		inputs <- input
		fmt.Fprintf(w, `{"candidates":[{"content":{"role":"model","parts":%s},"finishReason":"STOP"}]}`, ordered)
	}, nil)
	q := model.ChatRequest{Messages: []model.Message{{Role: api.User, Parts: []model.Part{{Text: "look"}}}}}
	first, err := c.Complete(t.Context(), q)
	if err != nil || first.Message.Continuation == nil {
		t.Fatalf("missing receipt: %v", err)
	}
	<-inputs
	q.Messages = append(q.Messages, first.Message)
	for _, call := range first.Message.ToolCalls {
		q.Messages = append(q.Messages, model.Message{Role: api.Tool, ToolCallID: call.ID, Parts: []model.Part{{Text: "ok"}}})
	}
	tracked := model.TrackReplay(q, true)
	if _, err = c.Complete(t.Context(), tracked); err != nil {
		t.Fatal(err)
	}
	next := <-inputs
	restored, err := json.Marshal(next.Contents[1].Parts)
	if err != nil || string(restored) != ordered || model.ReplayedBatches(tracked) != 1 {
		t.Fatal("signed parts merged or reordered")
	}
	c.key = func(string) string { return "rotated-fixture" }
	tracked = model.TrackReplay(q, true)
	if _, err = c.Complete(t.Context(), tracked); err != nil {
		t.Fatal(err)
	}
	fallback := <-inputs
	migrated, err := json.Marshal(fallback.Contents[1].Parts)
	if err != nil || strings.Contains(string(migrated), "sig-") || strings.Count(string(migrated), "skip_thought_signature_validator") != 1 || model.ReplayedBatches(tracked) != 0 {
		t.Fatal("signature survived rotation or missing migration fallback")
	}
}

func TestMigrationPlaceholderIsNotNativeState(t *testing.T) {
	var recorder partRecorder
	recorder.record(outputPart{Signature: "skip_thought_signature_validator"})
	if recorder.signed {
		t.Fatal("migration placeholder counted as a native signature")
	}
}
