package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/lamp-agent/lampos/providers"
	"go.opentelemetry.io/otel/attribute"
)

func TestToolCaptureUsesSessionPolicyAndDecodesEscapedSecrets(t *testing.T) {
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "memory")
	p, err := telemetry.Init(t.Context(), "lamp-runtime", telemetry.Config{ContentCaptureMode: "REDACTED_SAMPLED", DebugSessionIDs: []string{"debug-session"}})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Shutdown(context.Background())
	for _, id := range []string{"ordinary-session", "debug-session"} {
		s := harness.Session{ID: id}
		ctx := telemetry.WithCorrelation(t.Context(), telemetry.Correlation{SessionID: id})
		_, span := startTool(ctx, s, providers.ToolCall{Name: "lookup", Arguments: `{"q":"question \u0073k-abcdefghijklm"}`})
		toolOutput(span, "lookup", json.RawMessage(`{"reply":"answer user\u0040example.com"}`))
		telemetry.End(span, nil)
	}
	spans := p.Recorder.Ended()
	if len(spans) != 2 {
		t.Fatal("missing tool observations")
	}
	for i, span := range spans {
		attrs := fmt.Sprint(span.Attributes())
		if strings.Contains(attrs, "abcdefghijklm") || strings.Contains(attrs, "example.com") ||
			strings.Contains(attrs, "question") != (i == 1) || strings.Contains(attrs, "answer") != (i == 1) {
			t.Fatal("tool sampling or redaction failed")
		}
	}
}

func TestChatObservationUsesPinnedSummaryAndOnlyVisibleSkills(t *testing.T) {
	recorder := runtimeRecorder(t)
	state := newView()
	p := HarnessProfile{scoped: true, skillMounts: make(map[string]api.MountedSkill)}
	var want []string
	for _, name := range []string{"alpha", "beta", "revoked", "replaced"} {
		mount := api.MountedSkill{SkillName: name, BundleDigest: skillbundle.Digest([]byte(name))}
		state.Leases[name] = SkillLease{Mount: mount}
		if name == "revoked" {
			continue
		}
		if name == "replaced" {
			mount.BundleDigest = skillbundle.Digest([]byte("different"))
		} else {
			want = append(want, mount.BundleDigest)
		}
		p.SkillNames = append(p.SkillNames, name)
		p.skillMounts[name] = mount
	}
	slices.Sort(want)
	ctx := modelContext(t.Context(), state, p, harness.Window{Summary: &harness.SessionEvent{Seq: 90, CoveredThrough: 47}})
	_, err := (providers.Loopback{}).Complete(ctx, providers.ChatRequest{Messages: []providers.Message{{Role: api.User, Parts: []providers.Part{{Text: "question"}}}}})
	if err != nil {
		t.Fatal(err)
	}
	spans := recorder.Ended()
	if len(spans) != 1 || spans[0].Name() != "chat" {
		t.Fatal("missing model observation")
	}
	attrs := attribute.NewSet(spans[0].Attributes()...)
	epoch, _ := attrs.Value("lamp.context.compaction_epoch")
	digests, _ := attrs.Value("lamp.context.loaded_skill_digests")
	if epoch.AsInt64() != 90 || !slices.Equal(digests.AsStringSlice(), want) {
		t.Fatal("model metadata did not reflect projected context")
	}
}
