//go:build linux

package guestd

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"go.opentelemetry.io/otel/trace"
)

func TestGuestTraceFollowsDetachedJobBundleAndSnapshot(t *testing.T) {
	state, workspace := guestJobDirs(t)
	t.Setenv("LAMP_TELEMETRY_EXPORTER", "")
	p, err := telemetry.Init(t.Context(), "guest-test", telemetry.Config{Exporter: "memory"})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Shutdown(context.Background())
	cfg := Config{InstanceID: "trace-guest", Token: strings.Repeat("z", 40), EnableExec: true,
		Workspace: workspace, StateDir: state, SkillDir: filepath.Join(filepath.Dir(state), "skills")}
	server, client, _, _ := rpcGuest(t, cfg)
	ctx, root := telemetry.Start(t.Context(), "controller")
	defer root.End()
	const private = "private-guest-output"
	digest, data := guestBundleFixture(t, "scripts/probe.sh", "cat\n")
	if err := client.EnsureSkillBundle(ctx, digest, bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	q := ExecRequest{Key: "test-job", SessionID: "task", AgentID: "dot-default", AgentVersion: 1,
		Skill: &BundleCommand{Digest: digest, Name: "tiny-skill", Path: "scripts/probe.sh"}, Stdin: []byte(private)}
	submit, cancel := context.WithCancel(ctx)
	job, err := client.AttachOrStartJob(submit, q)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	var stdout bytes.Buffer
	if err = client.StreamJob(ctx, job.ID, 0, func(e Event) error {
		if e.Stream == "stdout" {
			stdout.Write(e.Data)
		}
		return nil
	}); err != nil || stdout.String() != private {
		t.Fatalf("detached command failed: %v", err)
	}
	server.jobs.wg.Wait()
	snapshot := wire.SnapshotRequest{Action: "capture", OperationID: "test-snapshot", SessionID: q.SessionID, AgentID: q.AgentID, AgentVersion: 1}
	if _, err = client.WorkspaceSnapshot(ctx, snapshot); err != nil {
		t.Fatal(err)
	}
	requests := make(map[trace.SpanID]bool)
	operations := map[string]int{"guestd.job.execute": 0, "guestd.skill.install": 0, "guestd.workspace.snapshot": 0}
	ended := p.Recorder.Ended()
	for _, span := range ended {
		if span.SpanContext().TraceID() != root.SpanContext().TraceID() {
			t.Fatalf("detached %s escaped controller trace", span.Name())
		}
		if span.Name() == "guestd.rpc" && span.Parent().SpanID() == root.SpanContext().SpanID() {
			requests[span.SpanContext().SpanID()] = true
		}
		metadata := fmt.Sprint(span.Attributes(), span.Events(), span.Status())
		if strings.Contains(metadata, private) || strings.Contains(metadata, cfg.Token) {
			t.Fatalf("private content in %s", span.Name())
		}
	}
	for _, span := range ended {
		if _, ok := operations[span.Name()]; ok {
			if !requests[span.Parent().SpanID()] {
				t.Fatalf("lost guest RPC parent for %s", span.Name())
			}
			operations[span.Name()]++
		}
	}
	for name, count := range operations {
		if count != 1 {
			t.Fatalf("%s executed %d times", name, count)
		}
	}
}
