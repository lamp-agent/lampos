package evalhost

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/lamp-agent/lampos/benchmarks/adapters/gaia"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/providers"
)

func TestNativeGAIAReadsScopedAttachmentBeforeGrading(t *testing.T) {
	ctx := context.Background()
	d, err := NewNativeEvalDriver(NativeEvalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	s := gaia.New("", d.RunGAIA)
	cases, err := s.Load(ctx, "")
	if err != nil || len(cases) != 1 {
		t.Fatalf("load %v %v", cases, err)
	}
	c := cases[0]
	r := eval.EpisodeRequest{RunID: "gaia-test", CaseID: c.ID, Input: c.Input, Trial: 1}
	got, err := s.RunEpisode(ctx, r)
	if err != nil {
		t.Fatal(err)
	}
	var sourceDigest, readDigest string
	for _, o := range got.Trace {
		var observation struct {
			Digest string `json:"digest"`
		}
		switch o.Type {
		case "artifact.stored", "artifact.read":
			if err := json.Unmarshal(o.Data, &observation); err != nil {
				t.Fatal(err)
			}
			if o.Type == "artifact.stored" {
				sourceDigest = observation.Digest
			} else {
				readDigest = observation.Digest
			}
		}
	}
	if sourceDigest == "" || sourceDigest != readDigest || got.Metrics.ArtifactBytes == nil || *got.Metrics.ArtifactBytes == 0 || got.Metrics.LLMSteps == nil || *got.Metrics.LLMSteps != 2 {
		t.Fatalf("GAIA missing model/artifact evidence: %+v", got)
	}
	g, err := s.GradeEpisode(ctx, c, got)
	if err != nil || !g.Passed {
		t.Fatalf("grade %+v %v output=%s", g, err, got.Output)
	}
	if _, err := d.RunGAIA(ctx, r, "read", "manifest.json", []byte("{}"), false); err == nil {
		t.Fatal("mounted data used the synthetic fixture model")
	}
}

type inspectingGAIAChat struct {
	gaiaFixtureChat
	t     *testing.T
	steps int
}

func (m *inspectingGAIAChat) Stream(ctx context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	m.steps++
	raw, err := json.Marshal(r)
	if err != nil {
		return err
	}
	if bytes.Contains(raw, []byte("private-answer")) || bytes.Contains(raw, []byte("private-annotation")) {
		m.t.Fatal("grading data reached evaluated chat")
	}
	return m.gaiaFixtureChat.Stream(ctx, r, emit)
}

func TestMountedGAIAUsesConfiguredChatAndAttachmentBytes(t *testing.T) {
	dir := t.TempDir()
	meta := []byte(`{"task_id":"local-mount","Question":"Read the tracking label in the manifest.","Level":1,"Final answer":"private-answer","file_name":"label.json","Annotator Metadata":{"Steps":"private-annotation"}}`)
	if err := os.WriteFile(filepath.Join(dir, "metadata.jsonl"), meta, 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "label.json"), []byte(`{"tracking_label":"Marble Ridge"}`), 0644); err != nil {
		t.Fatal(err)
	}
	chat := &inspectingGAIAChat{t: t}
	d, err := NewNativeEvalDriver(NativeEvalOptions{Chat: func(context.Context, providers.Role) (providers.ChatProvider, error) { return chat, nil }})
	if err != nil {
		t.Fatal(err)
	}
	s := gaia.New(dir, d.RunGAIA)
	ctx := context.Background()
	cases, err := s.Load(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	c := cases[0]
	got, err := s.RunEpisode(ctx, eval.EpisodeRequest{RunID: "mounted-gaia", CaseID: c.ID, Input: c.Input, Trial: 1})
	if err != nil {
		t.Fatal(err)
	}
	if chat.steps != 2 || string(got.Output) != `"Marble Ridge"` {
		t.Fatalf("steps %d, response %s", chat.steps, got.Output)
	}
	g, err := s.GradeEpisode(ctx, c, got)
	if err != nil || g.Passed {
		t.Fatalf("mounted file has a different answer: %+v %v", g, err)
	}
}
