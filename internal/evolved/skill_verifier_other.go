//go:build !linux

package evolved

import (
	"context"

	"github.com/lamp-agent/lampos/evolution/arena"
	"github.com/lamp-agent/lampos/evolution/mutator"
)

func configuredSkillVerifier(context.Context) func(context.Context, string, []mutator.SkillTestCase) error {
	return nil
}

func transformVerifier(bundleStore) func(context.Context, arena.ExecutionTarget) error { return nil }
