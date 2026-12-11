//go:build linux

package evolved

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"reflect"
	"strings"
	"syscall"
	"testing"

	"github.com/lamp-agent/lampos/api"
	evo "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/evolution/mutator"
	"github.com/lamp-agent/lampos/providers"
)

func requireSkillVerifier(t *testing.T) func(context.Context, string, []mutator.SkillTestCase) error {
	t.Helper()
	if _, err := os.Stat(skillPython); errors.Is(err, os.ErrNotExist) {
		t.Skip("Python 3 is unavailable")
	}
	probe := exec.CommandContext(t.Context(), skillPython, "-I", "-S", "-c", "import ctypes; ctypes.CDLL('libseccomp.so.2')")
	if err := probe.Run(); err != nil {
		t.Skip("libseccomp is unavailable")
	}
	usernsProbe := exec.CommandContext(t.Context(), skillPython, "-I", "-S", "-c", "pass")
	usernsProbe.Dir = "/"
	usernsProbe.Env = []string{"LANG=C.UTF-8", "LC_ALL=C.UTF-8", "TZ=UTC"}
	usernsProbe.SysProcAttr = &syscall.SysProcAttr{
		Cloneflags:  syscall.CLONE_NEWUSER | syscall.CLONE_NEWNET | syscall.CLONE_NEWPID | syscall.CLONE_NEWNS | syscall.CLONE_NEWIPC | syscall.CLONE_NEWUTS,
		UidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Geteuid(), Size: 1}},
		GidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getegid(), Size: 1}},
	}
	if err := usernsProbe.Run(); err != nil {
		t.Skipf("Linux unprivileged user namespace execution is restricted on this host: %v", err)
	}
	fixture := mutator.SkillTestCase{Input: json.RawMessage(`null`), ExpectedOutput: json.RawMessage(`null`)}
	if err := verifySkillCase(t.Context(), "print(input())\n", fixture); errors.Is(err, syscall.EPERM) || errors.Is(err, syscall.EACCES) {
		t.Skip("Linux namespace creation is unavailable")
	} else if err != nil {
		t.Fatalf("isolated worker probe failed: %v", err)
	}
	verify := configuredSkillVerifier(t.Context())
	if verify == nil {
		t.Fatal("healthy worker did not enable programmable verification")
	}
	return verify
}

func TestIsolatedSkillVerifier(t *testing.T) {
	verify := requireSkillVerifier(t)
	const source = `import json, csv, io, sys
data = json.load(sys.stdin)
rows = list(csv.reader(io.StringIO(data)))
print(json.dumps({'rows': rows, 'count': len(rows)}))
`
	cases := []mutator.SkillTestCase{
		{Input: json.RawMessage(`"name,value\nlabel,7\n"`), ExpectedOutput: json.RawMessage(`{"count":2.0,"rows":[["name","value"],["label","7"]]}`)},
		{Input: json.RawMessage(`""`), ExpectedOutput: json.RawMessage(`{"count":0,"rows":[]}`)},
	}
	if err := verify(t.Context(), source, cases); err != nil {
		t.Fatal(err)
	}
	cases[1].ExpectedOutput = json.RawMessage(`{"count":1,"rows":[]}`)
	if err := verify(t.Context(), source, cases); err == nil || !strings.Contains(err.Error(), "case 2") {
		t.Fatalf("expected mismatch in second fixture, got %v", err)
	}
	for _, invalid := range []string{
		`print('null'); print('null')`,
		`print('{"count":1,"count":2}')`,
		"while True:\n    pass\n",
	} {
		if err := verify(t.Context(), invalid, []mutator.SkillTestCase{{Input: json.RawMessage(`null`), ExpectedOutput: json.RawMessage(`null`)}, cases[1]}); err == nil {
			t.Fatal("accepted invalid or over-budget execution")
		}
	}
}

type skillArchitect struct {
	providers.Loopback
	reply string
}

func (a skillArchitect) Complete(context.Context, providers.ChatRequest) (providers.ChatResult, error) {
	return providers.ChatResult{Message: providers.Message{Role: api.Assistant, Parts: []providers.Part{{Text: a.reply}}}, FinishReason: "stop"}, nil
}

func TestSandboxVerifiedSkillSealsImmutableBundle(t *testing.T) {
	verify := requireSkillVerifier(t)
	const source = "import json\r\ndata = json.loads(input())\r\nprint(json.dumps(list(reversed(data))))\r\n"
	blueprint := json.RawMessage(`{"agent_id":"skill-demo","version":1,"sandbox_policy":"` + api.AgentSandboxEphemeral + `","tool_policy":{"allowed_tools":["load_skills","run_skill_script"]}}`)
	reply, err := json.Marshal(map[string]any{
		"diagnosis": "Records require reverse traversal.", "proposals": []any{map[string]any{"skill": map[string]any{
			"name": "reverse-records", "description": "Reverse records", "guidance": "Pass the records in their source order.",
			"script": source, "test_cases": []mutator.SkillTestCase{
				{Input: json.RawMessage(`[1,2,3]`), ExpectedOutput: json.RawMessage(`[3,2,1]`)},
				{Input: json.RawMessage(`["last","first"]`), ExpectedOutput: json.RawMessage(`["first","last"]`)},
			},
		}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	cas := skillbundle.NewMemory()
	s := mutator.Service{VerifySkill: verify, Bundles: cas, Resolve: func(context.Context, providers.Role) (providers.ChatProvider, error) {
		return skillArchitect{reply: string(reply)}, nil
	}}
	q := evo.SynthesisRequest{AgentID: "skill-demo", BaselineVersion: 1, Baseline: blueprint, Reserved: 1,
		Policy: evo.Policy{Enabled: true, Mode: evo.SuggestOnly, AllowedTargets: []string{evo.SkillCrystallization}},
		Inputs: []json.RawMessage{json.RawMessage(`{"prompt":"Reverse this list"}`)}}
	got, err := s.Synthesize(t.Context(), q)
	if err != nil || len(got.Proposals) != 1 || len(got.Proposals[0].SkillDigests) != 1 {
		t.Fatalf("verified synthesis failed: %+v, %v", got, err)
	}
	digest := got.Proposals[0].SkillDigests[0]
	object, err := cas.OpenBundle(t.Context(), digest)
	if err != nil {
		t.Fatal(err)
	}
	defer object.Close()
	var bundled string
	_, err = skillbundle.ReadManifest(t.Context(), digest, object, func(path string, _ int64, reader io.Reader) error {
		contents, err := io.ReadAll(reader)
		if path == "scripts/transform.py" {
			bundled = string(contents)
		}
		return err
	})
	if err != nil || bundled != strings.ReplaceAll(source, "\r\n", "\n") {
		t.Fatalf("immutable bundle does not contain the exact verified bytes: %v", err)
	}
}

func TestCanonicalSkillJSON(t *testing.T) {
	a, err := decodeSkillJSON([]byte(`{"a":[true,1.2500,-0.0],"b":9007199254740993}`))
	if err != nil {
		t.Fatal(err)
	}
	b, err := decodeSkillJSON([]byte(`{"b":9007199254740993.0,"a":[true,125e-2,0]}`))
	if err != nil || !reflect.DeepEqual(a, b) {
		t.Fatal("equivalent numbers or object field order differ", err)
	}
	c, err := decodeSkillJSON([]byte(`{"b":9007199254740992.0,"a":[true,125e-2,0]}`))
	if err != nil || reflect.DeepEqual(a, c) {
		t.Fatal("large unequal numbers compare equal", err)
	}
	value, err := decodeSkillJSON([]byte(`"\ud83c\udf31"`))
	if err != nil || value != "🌱" {
		t.Fatal("escaped surrogate pair does not decode correctly", err)
	}
	if _, err := decodeSkillJSON([]byte(`"\ud83c"`)); err == nil {
		t.Fatal("accepted lone escaped surrogate")
	}
}
