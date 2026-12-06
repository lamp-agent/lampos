//go:build !linux

package evolved

import (
	"context"

	"github.com/lamp-agent/lampos/evolution/mutator"
)

func configuredSkillVerifier(context.Context) func(context.Context, string, []mutator.SkillTestCase) error {
	return nil
}
