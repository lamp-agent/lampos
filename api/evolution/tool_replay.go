package evolution

import "github.com/lamp-agent/lampos/api"

// ToolReplayPolicy is a versioned behavior identifier, never a key or a
// provider receipt. Both modes execute through an isolated durable tool loop.
// Absence on an old tool campaign means its execution semantics are unknown.
type ToolReplayPolicy string

const (
	ToolReplayCheckpoint ToolReplayPolicy = "durable-v1/checkpoint"
	ToolReplayDisabled   ToolReplayPolicy = "durable-v1/disabled"
)

func ToolReplayForMode(mode string) (ToolReplayPolicy, error) {
	switch mode {
	case "checkpoint":
		return ToolReplayCheckpoint, nil
	case "disabled":
		return ToolReplayDisabled, nil
	default:
		return "", api.ErrInvalid
	}
}

func (p ToolReplayPolicy) Valid() bool {
	return p == ToolReplayCheckpoint || p == ToolReplayDisabled
}

// HasToolFixtures checks the entire frozen suite before partitioning. A
// holdout-only tool invocation still depends on the replay configuration.
func (s *AgentSuite) HasToolFixtures() bool {
	if s != nil {
		for _, c := range s.Cases {
			if len(c.ToolCalls) > 0 {
				return true
			}
		}
	}
	return false
}
