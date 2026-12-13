package pipeline

import (
	"crypto/sha256"
	"encoding/json"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
)

// Within a campaign every proposal is rebuilt against the same authorized
// baseline. Compare the materialized behavior, ignoring revision metadata,
// diagnosis, test data and the spelling of the patch that produced it.
func behaviorKey(raw json.RawMessage) ([sha256.Size]byte, bool) {
	var b struct {
		Prompt   string `json:"system_prompt"`
		Defaults struct {
			Steps  int `json:"max_steps"`
			Recent int `json:"max_recent_turns"`
		} `json:"harness_defaults"`
		Tools []struct {
			Name        string `json:"name"`
			Description string `json:"description"`
		} `json:"remote_tools,omitempty"`
		Mounted []api.MountedSkill `json:"mounted_skills,omitempty"`
	}
	if json.Unmarshal(raw, &b) != nil {
		return [sha256.Size]byte{}, false
	}
	canonical, _ := json.Marshal(b)
	return sha256.Sum256(canonical), true
}

func rejectDuplicates(l wire.Lease, proposals []wire.Proposal) {
	seen := make(map[[sha256.Size]byte]bool)
	remember := func(raw json.RawMessage) bool {
		k, ok := behaviorKey(raw)
		if !ok {
			// The existing store validation owns malformed proposals.
			return false
		}
		repeated := seen[k]
		seen[k] = true
		return repeated
	}
	remember(l.Baseline)
	for _, prior := range l.Campaign.Candidates {
		if prior.Version > 0 {
			remember(prior.Blueprint)
		}
	}
	for i, p := range proposals {
		if p.Rejection == "" && remember(p.Blueprint) {
			proposals[i] = wire.Proposal{Rejection: "duplicate_candidate"}
		}
	}
}
