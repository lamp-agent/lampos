package edge

import (
	"errors"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
)

func TestMountCapabilitiesCompatibilityAndPortRestrictions(t *testing.T) {
	for _, spec := range []MountSpec{{ExecPolicy: ReadOnly}, {ExecPolicy: ReadOnly, Capabilities: Capabilities{Read: true}}} {
		if err := spec.ValidateCapabilities(); err != nil || !spec.Capabilities.Allows(Read, 0) {
			t.Fatal("legacy read", err)
		}
		for _, op := range []string{Write, Delete, Exec, Preview} {
			if spec.Capabilities.Allows(op, 0) || spec.Capabilities.Allows(op, 5173) {
				t.Fatal("read-only mount admitted", op)
			}
		}
	}
	caps := Capabilities{Read: true, Write: true, Exec: true, PreviewPorts: []int{3000, 5173}}
	if (MountSpec{ExecPolicy: LocalOptIn, Capabilities: caps}).ValidateCapabilities() != nil ||
		!caps.Allows(Write, 0) || !caps.Allows(Delete, 0) || !caps.Allows(Exec, 0) || !caps.Allows(Preview, 5173) || caps.Allows(Preview, 3001) {
		t.Fatal("explicit grant mismatch")
	}
	if (MountSpec{ExecPolicy: ReadOnly, Capabilities: caps}).ValidateCapabilities() == nil {
		t.Fatal("read-only label accepted mutation flags")
	}
	for _, ports := range [][]int{{0}, {-1}, {65536}, {9222}, {3000, 3000}, make([]int, 65)} {
		caps.PreviewPorts = ports
		if err := caps.Validate(); err == nil || caps.Allows(Write, 0) {
			t.Fatal("malformed port grant accepted", ports)
		}
	}
}

func TestWorkspaceMutationPathsAndPayloadLimits(t *testing.T) {
	r := Request{Owner: api.Scope{TenantID: "tenant", UserID: "user"}, DeviceID: "device", MountID: "mount", SessionID: "session", RunID: "run", AgentID: api.DefaultAgentID, AgentVersion: 1, LeaseEpoch: 1, ToolCallID: "call", Operation: Write, Path: "dir/file"}
	r.Content = make([]byte, MaxWriteBytes)
	if err := r.Validate(); err != nil {
		t.Fatal(err)
	}
	r.Content = append(r.Content, 0)
	if !errors.Is(r.Validate(), api.ErrInvalid) {
		t.Fatal("oversized write")
	}
	r.Content = nil
	for _, p := range []string{".", ".git/HEAD", "dir/.GiT/hooks/post-commit", "GIT~1/index", "secret.key", "dir/.ssh/config", "dir/.env.test", "pairing.json", ".g\u200cit/HEAD"} {
		r.Path = p
		if !errors.Is(r.Validate(), api.ErrForbidden) {
			t.Errorf("expected protected mutation path %q to be forbidden", p)
		}
	}
	r.Path, r.Operation = "ok", Delete
	if err := r.Validate(); err != nil {
		t.Fatal(err)
	}
	r.Argv = []string{"unexpected"}
	if r.Validate() == nil {
		t.Fatal("delete accepted command arguments")
	}
}

func TestCommandArgumentBoundaries(t *testing.T) {
	if !ValidCommand([]string{"printf", "a b", ""}, ".", 0) {
		t.Fatal("valid argv")
	}
	for _, argv := range [][]string{nil, {""}, {"echo", "a\x00b"}, {strings.Repeat("a", 64<<10)}, make([]string, 257)} {
		if ValidCommand(argv, ".", 1) {
			t.Fatal("invalid argv admitted")
		}
	}
	for _, cwd := range []string{"", "../outside", ".git", "c:/temp"} {
		if ValidCommand([]string{"command"}, cwd, 1) {
			t.Fatalf("invalid cwd %q", cwd)
		}
	}
	if ValidCommand([]string{"command"}, ".", -1) || ValidCommand([]string{"command"}, ".", 301) {
		t.Fatal("timeout bounds")
	}
}
