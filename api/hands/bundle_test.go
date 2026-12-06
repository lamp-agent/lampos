package hands

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api/browserflow"
)

func TestDigestDispatchWireOmitsSourceAndInterpreter(t *testing.T) {
	q := RunRequest{BundleDigest: "sha256:" + strings.Repeat("d", 64), Skill: "timer", Path: "scripts/start.py", Lane: WorkerLane, SessionID: "task"}
	data, err := json.Marshal(q)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"skill_name", "script_rel_path", "bundle_digest", "session_id", "sandbox_lane"} {
		if fields[k] == nil {
			t.Fatal("missing field", k, string(data))
		}
	}
	if len(fields) != 5 {
		t.Fatal("unexpected digest fields", string(data))
	}
	var read RunRequest
	if err := json.Unmarshal(data, &read); err != nil || q.BundleDigest != read.BundleDigest || read.Skill != q.Skill || read.Path != q.Path || read.Lane != q.Lane {
		t.Fatal(read, err)
	}
	for _, bad := range []string{`,"script":"data"}`, `,"language":"sh"}`, `,"unknown":true}`} {
		if err := json.Unmarshal([]byte(strings.TrimSuffix(string(data), "}")+bad), &read); err == nil {
			t.Fatalf("accepted invalid bundle dispatch: %s", bad)
		}
	}
}

func TestBrowserWorkflowDispatchIsLimitedToTheDeclaredPersonalSkill(t *testing.T) {
	q := RunRequest{RunID: "run", OperationID: "op", SessionID: "session", AgentID: "research", AgentVersion: 1,
		BrowserWorkflow: true, TargetDomains: []string{"example.org"}, BundleDigest: "sha256:" + strings.Repeat("a", 64),
		Skill: "export", Path: browserflow.ScriptPath, Lane: PersonalLane, Stdin: json.RawMessage(`{"quarter":"Q4"}`)}
	b, err := json.Marshal(q)
	if err != nil {
		t.Fatal(err)
	}
	var got RunRequest
	if err = json.Unmarshal(b, &got); err != nil || !got.BrowserWorkflow || got.RunID != q.RunID || got.OperationID != q.OperationID || len(got.TargetDomains) != 1 || got.TargetDomains[0] != q.TargetDomains[0] {
		t.Fatal("lost browser dispatch identity", err)
	}
	for _, change := range []func(*RunRequest){
		func(q *RunRequest) { q.Lane = WorkerLane },
		func(q *RunRequest) { q.Path = "scripts/other.py" },
		func(q *RunRequest) { q.Args = []string{"input"} },
		func(q *RunRequest) { q.Env = map[string]string{"LAMP_SKILL_MODE": "x"} },
		func(q *RunRequest) { q.TargetDomains = nil },
		func(q *RunRequest) { q.TargetDomains = []string{"https://example.org"} },
		func(q *RunRequest) { q.TargetDomains = []string{"*.example.org"} },
		func(q *RunRequest) { q.BrowserWorkflow = false },
		func(q *RunRequest) { q.Stdin = json.RawMessage(`[]`) },
	} {
		bad := q
		change(&bad)
		if _, err := json.Marshal(bad); err == nil {
			t.Error("accepted invalid workflow dispatch")
		}
		raw, err := json.Marshal(scriptDispatch(bad))
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(raw, &got); err == nil {
			t.Error("accepted invalid workflow payload")
		}
	}
}

func TestDispatchRequiresPortableBundleScript(t *testing.T) {
	q := RunRequest{BundleDigest: "sha256:" + strings.Repeat("d", 64), Skill: "timer", Path: "scripts/start.py", Lane: WorkerLane}
	for _, change := range []func(*RunRequest){
		func(q *RunRequest) { q.Lane = "" },
		func(q *RunRequest) { q.BundleDigest = "" },
		func(q *RunRequest) { q.BundleDigest = "not-a-digest" },
		func(q *RunRequest) { q.Path = "references/note.py" },
		func(q *RunRequest) { q.Path = "scripts/unknown.xyz" },
		func(q *RunRequest) { q.Path = "scripts/../start.py" },
		func(q *RunRequest) { q.Skill = "" },
		func(q *RunRequest) { q.Env = map[string]string{"PYTHONPATH": "/tmp"} },
	} {
		bad := q
		change(&bad)
		if _, err := json.Marshal(bad); err == nil {
			t.Errorf("serialized invalid dispatch %#v", bad)
		}
		payload, err := json.Marshal(scriptDispatch(bad))
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(payload, &bad); err == nil {
			t.Errorf("accepted invalid payload %s", payload)
		}
	}
	for _, raw := range []string{`{}`, `null`, `{"skill":"timer","path":"scripts/start.py","language":"python","script":"print(1)"}`} {
		if err := json.Unmarshal([]byte(raw), &q); err == nil {
			t.Errorf("accepted %s", raw)
		}
	}
}
