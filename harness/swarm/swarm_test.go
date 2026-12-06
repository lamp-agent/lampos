package swarm

import (
	"encoding/json"
	"testing"
)

func TestSpecialistTaskInput(t *testing.T) {
	for _, tt := range []struct {
		agent, prompt, input string
		ok                   bool
	}{
		{"sys.deep-researcher@v1", "", "{}", true},
		{"sys.deep-researcher@stable", "", "{}", true},
		{"sys.deep-researcher", "raw", "", false},
		{"sys.deep-researcher", "", "[]", false},
		{"sys.deep-researcher", "raw", "{}", false},
		{"sys.deep-researcher@v01", "", "{}", false},
		{"ordinary", "prompt", "", true},
		{"ordinary", "", "{}", true},
	} {
		r := Request{Tasks: []Task{{Key: "task", Agent: tt.agent, Prompt: tt.prompt, Input: json.RawMessage(tt.input), MaxTokens: 400}}, Policy: "ALL", TimeoutSec: 30}
		if ok := r.Validate(5) == nil; ok != tt.ok {
			t.Errorf("%+v = %v", tt, ok)
		}
	}
}
