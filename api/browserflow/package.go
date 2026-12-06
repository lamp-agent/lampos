package browserflow

import (
	"encoding/json"
	"errors"
	"maps"
	"strings"
)

// SkillFiles renders the entire immutable replay package. Only declarative,
// validated data varies. No prompt, page text or model output is interpolated
// into the executable. Canonicalize the nested schema as well as the manifest
// so a PostgreSQL jsonb round trip cannot change the digest.
func SkillFiles(w Manifest) (map[string]string, error) {
	if err := w.Validate(); err != nil {
		return nil, err
	}
	var schema map[string]any
	if err := json.Unmarshal(w.InputSchema, &schema); err != nil {
		return nil, err
	}
	canonical, err := json.Marshal(schema)
	if err != nil {
		return nil, err
	}
	w.InputSchema = canonical
	manifest, err := json.Marshal(w)
	if err != nil {
		return nil, err
	}
	name, _ := json.Marshal(w.Name)
	domains, _ := json.Marshal(w.TargetDomains)
	sources, _ := json.Marshal(w.SourceTraceIDs)
	description, _ := json.Marshal("Replay a validated browser workflow on " + w.TargetDomains[0] + " in the current session.")
	guide := "---\nname: " + string(name) +
		"\ndescription: " + string(description) +
		"\nsandbox: personal_computer" +
		"\nskill_kind: " + Kind +
		"\ntarget_domains: " + string(domains) +
		"\ninput_schema: " + string(canonical) +
		"\nsource_trace_ids: " + string(sources) +
		"\nfallback_on_drift: true\n---\n" +
		"Use run_skill_script with script " + ScriptPath + " and stdin set to one JSON object matching " + string(canonical) +
		" on " + string(domains) + ". Use only values supplied by the owner. " +
		"On FALLBACK_TO_INTERACTIVE_BROWSER continue in the current tab from the failed step. " +
		"Do not repeat completed actions.\n"
	return map[string]string{
		"SKILL.md":   guide,
		ManifestPath: string(manifest) + "\n",
		ScriptPath:   strings.ReplaceAll(Script, "\r\n", "\n"),
	}, nil
}

// VerifyFiles admits exactly the reviewed program, guide and manifest. A
// script with additional imports or writes, an extra file, or a change to any
// declaration invalidates the package even if its outer archive was rehashed.
func VerifyFiles(w Manifest, files map[string]string) error {
	expected, err := SkillFiles(w)
	if err != nil {
		return err
	}
	if !maps.Equal(expected, files) {
		return errors.New("browser workflow package does not match its manifest")
	}
	return nil
}
