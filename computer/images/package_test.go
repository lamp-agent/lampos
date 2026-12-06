package images_test

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/rand"
	"io"
	"net"
	"os"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/computer/drivers"
	"github.com/lamp-agent/lampos/computer/drivers/dockerdev"
	"github.com/lamp-agent/lampos/computer/guestd"
	"github.com/lamp-agent/lampos/computer/security"
)

// Create a minimal pure-Python wheel locally; the guest needs no network.
func fixtureWheel(t *testing.T) *bytes.Reader {
	t.Helper()
	var archive bytes.Buffer
	w := zip.NewWriter(&archive)
	const info = "lamp_probe-1.0.dist-info/"
	for name, content := range map[string]string{
		"lamp_probe.py":   "value = 'installed-and-restored'\n",
		info + "METADATA": "Metadata-Version: 2.1\nName: lamp-probe\nVersion: 1.0\n\n",
		info + "WHEEL":    "Wheel-Version: 1.0\nGenerator: lamp-test\nRoot-Is-Purelib: true\nTag: py3-none-any\n",
		info + "RECORD":   "lamp_probe.py,,\n" + info + "METADATA,,\n" + info + "WHEEL,,\n" + info + "RECORD,,\n",
	} {
		entry, err := w.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := io.WriteString(entry, content); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return bytes.NewReader(archive.Bytes())
}

func TestGuestInstalledWheelSurvivesColdRestore(t *testing.T) {
	image := os.Getenv("LAMP_TEST_PACKAGE_IMAGE")
	if image == "" {
		t.Skip("set LAMP_TEST_PACKAGE_IMAGE to a built guest image")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		t.Fatal(err)
	}
	d, err := dockerdev.New(dockerdev.Config{Image: image, GuestKey: key})
	if err != nil {
		t.Fatal(err)
	}
	s := drivers.Spec{NodeID: "image-a", SandboxID: "wheel-" + rand.Text(), Generation: 1, Fence: 1, Owner: api.Scope{TenantID: "lamp-test", UserID: "image-test"}, Security: security.Default()}
	s.Security.DiskQuotaMB = 128
	const name = "lamp_probe-1.0-py3-none-any.whl"
	var archive bytes.Buffer
	for round := 0; round < 2; round++ {
		var source io.Reader
		if round == 1 {
			s.NodeID = "image-b"
			s.Generation++
			s.Fence++
			source = &archive
		}
		instance := s
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			if err := d.Destroy(cleanup, instance); err != nil {
				t.Error(err)
			}
		})
		if err := d.Boot(ctx, s, source); err != nil {
			t.Fatal(err)
		}
		token, err := drivers.GuestToken(key, s)
		if err != nil {
			t.Fatal(err)
		}
		client, err := guestd.NewClient(s.InstanceID(), token, func(ctx context.Context) (net.Conn, error) { return d.DialGuest(ctx, instance) })
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(client.Close)
		var argv []string
		if round == 0 {
			if err := client.WriteFile(ctx, "shared/"+name, fixtureWheel(t)); err != nil {
				t.Fatal(err)
			}
			argv = []string{"python3", "-m", "pip", "install", "--no-input", "--target", "/home/lamp/workspace/env/python", "--no-index", "--no-deps", "/home/lamp/workspace/shared/" + name}
		} else {
			argv = []string{"python3", "-I", "-c", `import sys; sys.path.insert(0,"/home/lamp/workspace/env/python"); import lamp_probe; assert lamp_probe.value == "installed-and-restored"`}
		}
		var output bytes.Buffer
		got, err := client.ExecCommand(ctx, guestd.ExecRequest{SessionID: "packages", AgentID: "dot-default", AgentVersion: 1, Key: "package-" + s.NodeID, Argv: argv}, func(e guestd.Event) error { _, err := output.Write(e.Data); return err })
		if err != nil || got.ExitCode == nil || *got.ExitCode != 0 {
			t.Fatalf("node %s: receipt=%+v err=%v output=%q", s.NodeID, got, err, output.String())
		}
		if round == 0 {
			if err := client.Quiesce(ctx); err != nil {
				t.Fatal(err)
			}
			if err := d.Pause(ctx, s); err != nil {
				t.Fatal(err)
			}
			if err := d.ExportWorkspace(ctx, s, &archive); err != nil {
				t.Fatal(err)
			}
			if err := d.Destroy(ctx, s); err != nil {
				t.Fatal(err)
			}
		}
	}
}
