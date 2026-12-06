package hands

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/pkg/admission"
)

// The fixture needs a preloaded builder containing git, python3 and GNU timeout.
func TestDockerSWEReadonlyEnvelope(t *testing.T) {
	base := os.Getenv("LAMP_TEST_SWE_BASE_IMAGE")
	if runtime.GOOS != "linux" || base == "" {
		t.Skip("set LAMP_TEST_SWE_BASE_IMAGE to a local Linux fixture")
	}
	ctx, stop := context.WithTimeout(t.Context(), time.Minute)
	defer stop()
	stage := t.TempDir()
	tree := filepath.Join(stage, "tree")
	if err := os.Mkdir(tree, 0755); err != nil {
		t.Fatal(err)
	}
	run := func(bin string, args ...string) string {
		t.Helper()
		c := exec.CommandContext(ctx, bin, args...)
		c.Dir = tree
		output, err := c.CombinedOutput()
		if err != nil {
			t.Fatal(err, string(output))
		}
		return strings.TrimSpace(string(output))
	}
	run("git", "init", "-q")
	if err := os.WriteFile(filepath.Join(tree, "question.txt"), []byte("old\n"), 0644); err != nil {
		t.Fatal(err)
	}
	run("git", "add", "question.txt")
	run("git", "-c", "user.name=swe", "-c", "user.email=swe@localhost", "commit", "-qm", "base")
	commit := run("git", "rev-parse", "HEAD")
	// An ignored build artifact must also fit on the instance's work disk.
	if err := os.WriteFile(filepath.Join(tree, "generated.bin"), make([]byte, 2<<20), 0644); err != nil {
		t.Fatal(err)
	}
	const recipe = `ARG BASE
FROM ${BASE}
COPY tree /opt/lamp/swe-base/
RUN ln -s /tmp/testbed /testbed
ARG BASE_COMMIT
LABEL io.lamp.swe.layout="readonly-tmpfs-v1" io.lamp.swe.base-commit="${BASE_COMMIT}"
`
	if err := os.WriteFile(filepath.Join(stage, "Dockerfile"), []byte(recipe), 0644); err != nil {
		t.Fatal(err)
	}
	tag := "lamp-swe-envelope:" + freshID()
	run("docker", "build", "--network=none", "--pull=false", "--build-arg", "BASE="+base, "--build-arg", "BASE_COMMIT="+commit, "-q", "-t", tag, stage)
	t.Cleanup(func() {
		cl, end := context.WithTimeout(context.Background(), 15*time.Second)
		defer end()
		if output, err := exec.CommandContext(cl, "docker", "image", "rm", tag).CombinedOutput(); err != nil {
			t.Error(err, string(output))
		}
	})
	profile := admission.DefaultSandboxEnvelope()
	profile.DiskQuotaMB = 8
	d, err := NewDocker(DockerConfig{WorkerImage: base, DesktopImage: base, Envelope: &profile})
	if err != nil {
		t.Fatal(err)
	}
	id := run("docker", "image", "inspect", "--format", "{{.Id}}", tag)
	ref := wire.SWERef{InstanceID: "fixture-1", Repo: "lamp/fixture", BaseCommit: commit}
	d.swe = map[string]sweImage{ref.InstanceID: {SWERef: ref, ImageID: id}}
	if err = d.checkSWEImages(ctx); err != nil {
		t.Fatal(err)
	}
	read := wire.SWERequest{SWERef: ref, Operation: "read", Path: "question.txt"}
	got, err := d.runSWE(ctx, read)
	if err != nil || got.Text != "old\n" {
		t.Fatal("source read", got, err)
	}
	patch := "diff --git a/question.txt b/question.txt\n--- a/question.txt\n+++ b/question.txt\n@@ -1 +1 @@\n-old\n+new\n"
	diff := wire.SWERequest{SWERef: ref, Operation: "diff", Patch: patch}
	got, err = d.runSWE(ctx, diff)
	if err != nil || got.InvalidPatch || !strings.Contains(got.Text, "+new") {
		t.Fatal("isolated diff", got, err)
	}
	d.cfg.Envelope.DiskQuotaMB = 1
	if _, err = d.runSWE(ctx, diff); err == nil {
		t.Fatal("oversized checkout escaped the 1 MiB work disk")
	}
	got, err = d.runSWE(ctx, read)
	if err != nil || got.Text != "old\n" {
		t.Fatal("base changed across operations", got, err)
	}
	bad := d.swe[ref.InstanceID]
	bad.BaseCommit = strings.Repeat("0", 40)
	if err := d.checkSWEImageBatch(ctx, []sweImage{bad}); err == nil {
		t.Fatal("accepted a mismatched image commit")
	}
}
