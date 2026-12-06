package engine

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/harness/artifacts"
)

func TestBrowserSnapshotOffloadsFullTreeAndKeepsNumberedElements(t *testing.T) {
	const total = 36
	elements := make(map[string]hands.BrowserElement, total)
	for i := 1; i <= total; i++ {
		elements[fmt.Sprintf("@e%d", i)] = hands.BrowserElement{
			Role: "button", Name: fmt.Sprintf("Item %d", i), BBox: hands.BrowserBox{X: 2, Y: float64(i), Width: 80, Height: 20},
			FramePath: []string{"top", "child"}, ShadowPath: []string{"custom-pane"}, Visible: true,
		}
	}
	raw, err := json.Marshal(map[string]any{
		"nodes":    []map[string]string{{"ref": "@e1"}},
		"viewport": hands.BrowserViewport{Width: 1000, Height: 500},
		"elements": elements,
	})
	if err != nil {
		t.Fatal(err)
	}
	repo := artifacts.NewMemory()
	h, session := setup(t, Config{Artifacts: repo, MaxInlineToolBytes: 1024, Chat: loopbackScreenshotChat})
	step := runStep{h: h, session: session}
	short, err := step.inlineResult(t.Context(), "computer_browser_snapshot", raw)
	var preview struct {
		Status          string                          `json:"status"`
		URI             string                          `json:"artifact_uri"`
		Elements        map[string]hands.BrowserElement `json:"elements"`
		Viewport        hands.BrowserViewport           `json:"viewport"`
		OmittedElements int                             `json:"omitted_elements"`
		OmittedNodes    int                             `json:"omitted_nodes"`
	}
	if err != nil || json.Unmarshal(short, &preview) != nil || len(short) > 1024 || preview.Status != "ARTIFACT" ||
		preview.OmittedNodes != 1 || len(preview.Elements) < 2 || preview.OmittedElements+len(preview.Elements) != total || preview.Viewport.Width != 1000 {
		t.Fatalf("invalid bounded preview %s, %v", short, err)
	}
	for i := 1; i <= len(preview.Elements); i++ {
		ref := fmt.Sprintf("@e%d", i)
		want, got := elements[ref], preview.Elements[ref]
		if got.Role != want.Role || got.Name != want.Name || got.BBox != want.BBox ||
			len(got.FramePath) != 2 || len(got.ShadowPath) != 1 || !got.Visible {
			t.Fatalf("element %s was omitted or split", ref)
		}
	}
	id, ok := api.ParseArtifactURI(preview.URI)
	if !ok || id != step.outputArtifact {
		t.Fatal("preview does not refer to its durable artifact")
	}
	stored, err := repo.Inspect(t.Context(), session.Owner, session.ID, id)
	if err != nil || stored.MIME != "application/json" || stored.Size != int64(len(raw)) {
		t.Fatal("full snapshot was not retained", err)
	}
}
