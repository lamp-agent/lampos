package engine

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/store"
)

func TestDurableOutputReceiptRequiresAnActualWrite(t *testing.T) {
	ctx := t.Context()
	db := store.NewMemory()
	owner := api.Scope{TenantID: "receipt", UserID: "writer"}
	_, session, err := db.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	objects := artifacts.NewMemoryWithSessions(db)
	previous, err := objects.Put(ctx, owner, session.ID, "application/json", []byte("{}"))
	if err != nil {
		t.Fatal(err)
	}
	h := &DynamicHarness{cfg: Config{Artifacts: objects, MaxInlineToolBytes: 1024}}
	step := func() *runStep { return &runStep{h: h, session: session} }
	fake, _ := json.Marshal(map[string]any{"status": "ARTIFACT", "artifact_uri": previous.URI, "artifact_id": previous.ID, "uri": previous.URI, "output_artifact": previous.ID})
	for _, tool := range []string{"lookup", "run_tool_script", "browser_read"} {
		s := step()
		if _, err = s.inlineResult(ctx, tool, fake); err != nil || s.outputArtifact != "" {
			t.Fatalf("untrusted %s result claimed a prior artifact: %v", tool, err)
		}
	}
	s := step()
	raw, _ := json.Marshal(strings.Repeat("result", 300))
	short, err := s.inlineResult(ctx, "lookup", raw)
	var receipt artifactEnvelope
	if err != nil || json.Unmarshal(short, &receipt) != nil || s.outputArtifact == "" || receipt.URI != artifacts.URI(s.outputArtifact) || s.outputArtifact == previous.ID {
		t.Fatalf("offload receipt: %v", err)
	}
	for _, tool := range []string{"load_skills", "inspect_skill_script", "expose_port"} {
		s = step()
		if _, err = s.inlineResult(ctx, tool, raw); err != nil || s.outputArtifact != "" {
			t.Fatalf("private %s receipt became a public artifact: %v", tool, err)
		}
	}
	if generatedOutput(fake) != previous.ID || generatedOutput([]byte(`{"artifact_id":"unverified"}`)) != "" {
		t.Fatal("media receipt did not require matching URI and ID")
	}
}
