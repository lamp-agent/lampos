package swarm

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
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
	return nil
}

func Schema(max int) json.RawMessage {
	return json.RawMessage(fmt.Sprintf(`{"type":"object","additionalProperties":false,"required":["tasks","join_policy","timeout_sec"],"properties":{"tasks":{"type":"array","minItems":1,"maxItems":%d,"items":{"type":"object","additionalProperties":false,"properties":{"task_key":{"type":"string","pattern":"^[a-zA-Z0-9_.-]{1,64}$"},"target_agent_id":{"type":"string"},"prompt":{"type":"string","minLength":1,"maxLength":8192},"input":{"type":"object"},"max_tokens":{"type":"integer","minimum":1,"maximum":1073741824}},"required":["task_key","target_agent_id","max_tokens"],"oneOf":[{"required":["prompt"]},{"required":["input"]}]}},"join_policy":{"enum":["ALL","QUORUM"]},"quorum_count":{"type":"integer","minimum":1},"timeout_sec":{"type":"integer","minimum":1,"maximum":86400}}}`, max))
}

// Summary bounds synthesis input for every member, including short reports.
func Summary(text string) string {
	if len(text) <= 512 {
		return text
	}
	limit := 509
	for !utf8.RuneStart(text[limit]) {
		limit--
	}
	return text[:limit] + "…"
}
