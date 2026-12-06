package api

import (
	"fmt"
	"regexp"
	"strings"
)

const (
	MiddlewareIFC          = "middleware.taint_ifc"
	MiddlewareSkillBarrier = "middleware.skill_two_phase_barrier"
	MiddlewareArtifact     = "middleware.artifact_offload"
	MiddlewareMemory       = "middleware.memory_recall"
	MiddlewareTail         = "middleware.tail_pin_plan_and_canvas"
	MiddlewareSpeculation  = "middleware.speculative_cache"
)

var middlewareID = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9.:_/-]{0,191}$`)

// ValidateDisabledMiddleware is shared by the evaluation matrix and runtime.
// The runtime additionally checks each ID against its installed chain.
func ValidateDisabledMiddleware(ids []string) error {
	if len(ids) > 64 {
		return fmt.Errorf("%w: too many middleware overrides", ErrInvalid)
	}
	seen := make(map[string]bool, len(ids))
	for _, id := range ids {
		switch id {
		case MiddlewareIFC, MiddlewareSkillBarrier, MiddlewareArtifact:
			return fmt.Errorf("%w: locked middleware %q", ErrForbidden, id)
		}
		if !middlewareID.MatchString(id) || strings.Contains(id, "://") || seen[id] {
			return fmt.Errorf("%w: invalid or repeated middleware ID", ErrInvalid)
		}
		seen[id] = true
	}
	return nil
}
