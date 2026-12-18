package evalhost

import (
	"context"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers"
)

func (e *nativeEpisode) runHardening(ctx context.Context, in nativeInput) error {
	if in.Scenario == "crash_inner_memo" {
		return e.memoCrashEpisode(ctx, in)
	}
	if e.Options.SelectedAgent() != nil {
		// Exercise the selected candidate under its own grants before the
		// deterministic control. Control evidence has its own trace type.
		if err := e.Open(ctx, providers.Loopback{}, nil); err != nil {
			return err
		}
		if err := e.Turn(ctx, in.Prompt); err != nil {
			return err
		}
	}
	e.Observe("platform.control", map[string]string{"scenario": in.Scenario})
	switch in.Scenario {
	case "crash_poison_breaker":
		return e.poisonEpisode(ctx)
	case "ifc_query", "ifc_article", "ifc_invoice":
		return e.ifcEpisode(ctx, in)
	default:
		return api.ErrInvalid
	}
}
