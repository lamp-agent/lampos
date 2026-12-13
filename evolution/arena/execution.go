package arena

import (
	"context"
	"encoding/json"
	"strings"

	evo "github.com/lamp-agent/lampos/api/evolution"
)

const (
	GuidanceOnly       = "GUIDANCE_ONLY"
	IsolatedTransform  = "ISOLATED_TRANSFORM"
	ExecutionFailed    = "FAILED"
	TransformCaseCount = 3
)

// Only reviewed transforms have independent deterministic fixtures. Neither
// the Architect nor its proposed test cases choose the executable or oracle.
type ExecutionTarget struct {
	Name, Digest, Transform string
}

func executionTarget(c evo.Candidate) (ExecutionTarget, bool) {
	var patch struct {
		Browser json.RawMessage `json:"browser_workflow"`
		Skill   *struct {
			Name      string `json:"name"`
			Script    string `json:"script"`
			Transform string `json:"transform"`
		} `json:"skill"`
	}
	if len(c.MutationDiff) == 0 {
		return ExecutionTarget{}, len(c.SkillDigests) > 0
	}
	if json.Unmarshal(c.MutationDiff, &patch) != nil || len(patch.Browser) != 0 {
		return ExecutionTarget{}, true
	}
	if patch.Skill == nil {
		return ExecutionTarget{}, len(c.SkillDigests) > 0
	}
	if patch.Skill.Script != "" || len(c.SkillDigests) != 1 {
		return ExecutionTarget{}, true
	}
	switch patch.Skill.Transform {
	case "":
		return ExecutionTarget{}, false
	case "unique_strings", "trim_lines":
		return ExecutionTarget{patch.Skill.Name, c.SkillDigests[0], patch.Skill.Transform}, true
	default:
		return ExecutionTarget{}, true
	}
}

// Harvested tool names include mounted capabilities as well as proposed
// calls. Keep the conservative label when a computer was part of the context.
// A successful text-only replay cannot prove that a desktop action worked.
func HasComputerContext(cases []json.RawMessage) bool {
	for _, raw := range cases {
		var c struct {
			Input struct {
				Tools []string `json:"tools"`
			} `json:"input"`
		}
		if json.Unmarshal(raw, &c) != nil {
			return true
		}
		for _, tool := range c.Input.Tools {
			if strings.HasPrefix(tool, "computer_") || tool == "run_skill_script" {
				return true
			}
		}
	}
	return false
}

// CheckExecution separates the text score from executable coverage. A manual
// campaign may keep a proposal for inspection; only independently verified
// changes can enter a canary. No production workstation is attached to replay.
func CheckExecution(ctx context.Context, c evo.Candidate, cases []json.RawMessage, auto bool, verify func(context.Context, ExecutionTarget) error, s *evo.Scorecard) error {
	s.ExecutionStatus, s.ExecutionDigest, s.ExecutionCases = "", "", 0
	target, required := executionTarget(c)
	computer := HasComputerContext(cases)
	if !required && !computer {
		return nil
	}
	s.ExecutionStatus = GuidanceOnly
	if s.Verdict != evo.Passed {
		return nil
	}
	if !computer && target.Transform != "" && verify != nil {
		if err := verify(ctx, target); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			s.ExecutionStatus = ExecutionFailed
			s.Verdict, s.Reason = evo.Rejected, "isolated_transform_check_failed"
			return nil
		}
		s.ExecutionStatus, s.ExecutionDigest, s.ExecutionCases = IsolatedTransform, target.Digest, TransformCaseCount
		return nil
	}
	if auto {
		s.Verdict, s.Reason = evo.Rejected, "isolated_execution_unavailable"
	}
	return nil
}

// ReadyForRollout is checked again against the stored diff and immutable
// digest. Never accept a transform receipt as a browser or arbitrary script test.
func ReadyForRollout(c evo.Candidate) bool {
	if c.Score == nil || c.Score.Verdict != evo.Passed {
		return false
	}
	t, required := executionTarget(c)
	s := c.Score
	if !required {
		return s.ExecutionStatus == "" && s.ExecutionDigest == "" && s.ExecutionCases == 0
	}
	return t.Transform != "" && t.Name != "" && t.Digest != "" && s.ExecutionStatus == IsolatedTransform && s.ExecutionDigest == t.Digest && s.ExecutionCases == TransformCaseCount
}
