package swarm

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
)

type Task struct {
	Key       string          `json:"task_key"`
	Agent     string          `json:"target_agent_id"`
	Prompt    string          `json:"prompt,omitempty"`
	Input     json.RawMessage `json:"input,omitempty"`
	MaxTokens int64           `json:"max_tokens"`
	DependsOn []string        `json:"depends_on,omitempty"`
}
type Request struct {
	Tasks      []Task `json:"tasks"`
	Policy     string `json:"join_policy"`
	Quorum     int    `json:"quorum_count,omitempty"`
	TimeoutSec int    `json:"timeout_sec"`
}

var taskKey = regexp.MustCompile(`^[a-zA-Z0-9_.-]{1,64}$`)

func (r Request) Validate(maximum int) error {
	if len(r.Tasks) < 1 || len(r.Tasks) > maximum || r.TimeoutSec < 1 || r.TimeoutSec > 86400 ||
		(r.Policy != "ALL" && r.Policy != "QUORUM") || (r.Policy == "ALL" && r.Quorum != 0) ||
		(r.Policy == "QUORUM" && (r.Quorum < 1 || r.Quorum > len(r.Tasks))) {
		return fmt.Errorf("%w: invalid swarm size, join policy or timeout", api.ErrInvalid)
	}
	keys := make(map[string]bool, len(r.Tasks))
	for _, t := range r.Tasks {
		id, _, err := api.ParseAgentReference(t.Agent)
		input := bytes.TrimSpace(t.Input)
		text := len(t.Input) == 0 && strings.TrimSpace(t.Prompt) != "" && len(t.Prompt) <= 8192 && !api.IsSystemAgentID(id)
		typed := t.Prompt == "" && len(input) > 0 && len(t.Input) <= 64<<10 && input[0] == '{' && json.Valid(input)
		if !taskKey.MatchString(t.Key) || keys[t.Key] || err != nil || (!text && !typed) || t.MaxTokens < 1 || t.MaxTokens > 1<<30 {
			return fmt.Errorf("%w: invalid or duplicate swarm task", api.ErrInvalid)
		}
		keys[t.Key] = true
	}
	if _, err := r.TopoWaves(); err != nil {
		return err
	}
	return nil
}

// TopoWaves validates task dependencies and partitions tasks into acyclic
// topological execution waves.
func (r Request) TopoWaves() ([][]int, error) {
	indexByKey := make(map[string]int, len(r.Tasks))
	for i, t := range r.Tasks {
		indexByKey[t.Key] = i
	}
	inDegree := make([]int, len(r.Tasks))
	dependents := make([][]int, len(r.Tasks))
	for i, t := range r.Tasks {
		seenDep := make(map[string]bool, len(t.DependsOn))
		for _, dep := range t.DependsOn {
			if dep == t.Key || seenDep[dep] {
				return nil, fmt.Errorf("%w: invalid swarm dependency %q on task %q", api.ErrInvalid, dep, t.Key)
			}
			upIdx, ok := indexByKey[dep]
			if !ok {
				return nil, fmt.Errorf("%w: unknown swarm dependency %q on task %q", api.ErrInvalid, dep, t.Key)
			}
			seenDep[dep] = true
			inDegree[i]++
			dependents[upIdx] = append(dependents[upIdx], i)
		}
	}
	var waves [][]int
	processed := 0
	var ready []int
	for i, deg := range inDegree {
		if deg == 0 {
			ready = append(ready, i)
		}
	}
	for len(ready) > 0 {
		slices.Sort(ready)
		waves = append(waves, ready)
		processed += len(ready)
		var next []int
		for _, u := range ready {
			for _, v := range dependents[u] {
				inDegree[v]--
				if inDegree[v] == 0 {
					next = append(next, v)
				}
			}
		}
		ready = next
	}
	if processed != len(r.Tasks) {
		return nil, fmt.Errorf("%w: swarm depends_on graph contains a cycle", api.ErrInvalid)
	}
	return waves, nil
}

// HasDependencies reports whether any task declares upstream dependencies.
func (r Request) HasDependencies() bool {
	return slices.ContainsFunc(r.Tasks, func(t Task) bool { return len(t.DependsOn) > 0 })
}

func Schema(max int) json.RawMessage {
	return json.RawMessage(fmt.Sprintf(`{"type":"object","additionalProperties":false,"required":["tasks","join_policy","timeout_sec"],"properties":{"tasks":{"type":"array","minItems":1,"maxItems":%d,"items":{"type":"object","additionalProperties":false,"properties":{"task_key":{"type":"string","pattern":"^[a-zA-Z0-9_.-]{1,64}$"},"target_agent_id":{"type":"string"},"prompt":{"type":"string","minLength":1,"maxLength":8192},"input":{"type":"object"},"max_tokens":{"type":"integer","minimum":1,"maximum":1073741824},"depends_on":{"type":"array","items":{"type":"string","pattern":"^[a-zA-Z0-9_.-]{1,64}$"},"maxItems":64}},"required":["task_key","target_agent_id","max_tokens"],"oneOf":[{"required":["prompt"]},{"required":["input"]}]}},"join_policy":{"enum":["ALL","QUORUM"]},"quorum_count":{"type":"integer","minimum":1},"timeout_sec":{"type":"integer","minimum":1,"maximum":86400}}}`, max))
}

// Summary bounds synthesis input for a single short report.
func Summary(text string) string {
	return StructuredSummary(text, "", int64(len(text)), 512)
}

// StructuredSummary builds a bounded synthesis summary retaining conclusion,
// citations, and detail artifact reference up to maxBytes (capped at 2048).
func StructuredSummary(text, detailURI string, totalBytes int64, maxBytes int) string {
	if maxBytes <= 0 || maxBytes > 2048 {
		maxBytes = 2048
	}
	if len(text) <= maxBytes && detailURI == "" {
		return text
	}
	suffix := ""
	if detailURI != "" {
		suffix = fmt.Sprintf("\n[detail_uri=%s total_bytes=%d]", detailURI, totalBytes)
	}
	budget := maxBytes - len(suffix)
	if budget < 64 {
		budget = 64
	}
	if len(text) <= budget {
		return text + suffix
	}
	limit := budget - 3
	if limit < 0 {
		limit = 0
	}
	if limit > len(text) {
		limit = len(text)
	}
	for limit > 0 && !utf8.RuneStart(text[limit]) {
		limit--
	}
	return text[:limit] + "…" + suffix
}
