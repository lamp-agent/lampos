package mutator

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/harness/skills/bundler"
)

type skillSpec struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Guidance    string          `json:"guidance"`
	Reference   string          `json:"reference,omitempty"`
	Transform   string          `json:"transform,omitempty"`
	Script      string          `json:"script,omitempty"`
	TestCases   []SkillTestCase `json:"test_cases,omitempty"`
}

// SkillTestCase holds synthetic JSON data for the isolated verifier.
type SkillTestCase struct {
	Input          json.RawMessage `json:"input"`
	ExpectedOutput json.RawMessage `json:"expected_output"`
}

const programmableScriptPath = "scripts/transform.py"

func canScript(b blueprint) bool {
	return b.grants("run_skill_script") && (b.SandboxPolicy == api.AgentSandboxEphemeral || b.SandboxPolicy == api.AgentSandboxPersonal || b.SandboxPolicy == api.AgentSandboxHybridEdge)
}

// The reviewed transforms retain the original executable and documentation.
const transformPreamble = `# Usage: Supply at most 64 KiB of JSON on stdin.
import json
import sys

raw = sys.stdin.buffer.read(65537)
if len(raw) > 65536:
    raise SystemExit("Input exceeds 64 KiB")
value = json.loads(raw)
`
const uniqueStrings = `if not isinstance(value, list) or not all(isinstance(item, str) for item in value):
    raise SystemExit("Expected a JSON list of strings")
print(json.dumps(list(dict.fromkeys(value))))
`
const trimLines = `if not isinstance(value, str):
    raise SystemExit("Expected a JSON string")
print(json.dumps([line.strip() for line in value.splitlines() if line.strip()]))
`

// ReviewedTransform returns the exact source allowed in the offline transform
// lane. The worker compares it with the digest-bound CAS bytes before testing.
func ReviewedTransform(name string) (string, bool) {
	switch name {
	case "unique_strings":
		return transformPreamble + uniqueStrings, true
	case "trim_lines":
		return transformPreamble + trimLines, true
	default:
		return "", false
	}
}

func normalizeDocument(v string) string {
	return strings.ReplaceAll(strings.TrimSpace(v), "\r\n", "\n") + "\n"
}

func buildSkill(ctx context.Context, b blueprint, spec skillSpec) (bundler.Bundle, string, error) {
	var zero bundler.Bundle
	if !skillbundle.ValidName(spec.Name) || !textOK(spec.Description, 256) || strings.ContainsAny(spec.Description, "\r\n") || !textOK(spec.Guidance, 16384) || (spec.Reference != "" && !textOK(spec.Reference, 8192)) {
		return zero, "invalid_skill_document", nil
	}
	description, _ := json.Marshal(strings.TrimSpace(spec.Description))
	files := map[string]string{"SKILL.md": "---\nname: " + spec.Name + "\ndescription: " + string(description) + "\nsandbox: headless\n---\n" + normalizeDocument(spec.Guidance)}
	if spec.Reference != "" {
		files["references/notes.md"] = normalizeDocument(spec.Reference)
	}
	if spec.Script == "" && spec.TestCases != nil || spec.Script != "" && spec.Transform != "" {
		return zero, "invalid_skill_script_specification", nil
	}
	if spec.Transform != "" {
		if !canScript(b) {
			return zero, "skill_script_outside_parent_grant", nil
		}
		source, ok := ReviewedTransform(spec.Transform)
		if !ok {
			return zero, "unknown_local_transform", nil
		}
		files["scripts/transform.py"] = source
		files["SKILL.md"] += "\nRun scripts/transform.py with the JSON input on stdin.\n"
	}
	if spec.Script != "" {
		if !canScript(b) {
			return zero, "skill_script_outside_parent_grant", nil
		}
		if !textOK(spec.Script, maxSkillScriptBytes) || LintSkillScript(spec.Script) != nil {
			return zero, "invalid_skill_script", nil
		}
		if len(spec.TestCases) < 2 || len(spec.TestCases) > 16 {
			return zero, "invalid_skill_test_cases", nil
		}
		for _, pair := range spec.TestCases {
			for _, value := range []json.RawMessage{pair.Input, pair.ExpectedOutput} {
				if !json.Valid(value) || !textOK(string(value), 8<<10) {
					return zero, "invalid_skill_test_cases", nil
				}
			}
		}
		files[programmableScriptPath] = spec.Script
		files["SKILL.md"] += "\nRun " + programmableScriptPath + " with one JSON value on stdin. Read one JSON value on stdout.\n"
	}
	bundle, err := bundler.Build(ctx, spec.Name, files)
	return bundle, "", err
}
