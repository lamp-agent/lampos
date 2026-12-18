// Package evalhost runs the standalone benchmark matrix and resilience drills.
// Production services only share the isolated trial harness and Arena controls.
package evalhost

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/lamp-agent/lampos/api"
	wirehands "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/gateway"
	"github.com/lamp-agent/lampos/providers"
)

type NativeEvalOptions = gateway.TrialOptions

type NativeEvalDriver struct {
	*gateway.TrialDriver
	rewind wirehands.EvalRewindFixture
}

func NewNativeEvalDriver(opts NativeEvalOptions) (*NativeEvalDriver, error) {
	d, err := gateway.NewTrialDriver(opts)
	if err != nil {
		return nil, err
	}
	return &NativeEvalDriver{TrialDriver: d}, nil
}

func (d *NativeEvalDriver) WithChatFixture(model string, p providers.ChatProvider) *NativeEvalDriver {
	return &NativeEvalDriver{TrialDriver: d.TrialDriver.WithChatFixture(model, p), rewind: d.rewind}
}

type nativeInput = gateway.TrialInput

type nativeEpisode struct {
	*gateway.EvalTrial
	rewind         wirehands.EvalRewindFixture
	finishLiveView func() error
}

func (d *NativeEvalDriver) episode(ctx context.Context, req eval.EpisodeRequest) (*nativeEpisode, error) {
	trial, err := d.BeginTrial(ctx, req)
	if err != nil {
		return nil, err
	}
	return &nativeEpisode{EvalTrial: trial, rewind: d.rewind}, nil
}

func (d *NativeEvalDriver) RunEpisode(ctx context.Context, req eval.EpisodeRequest) (eval.EpisodeResult, error) {
	if len(req.Input) > 2<<20 {
		return eval.EpisodeResult{}, api.ErrInvalid
	}
	var in nativeInput
	if err := json.Unmarshal(req.Input, &in); err != nil {
		return eval.EpisodeResult{}, err
	}
	switch in.Scenario {
	case "harvested", "chat", "stable_prefix", "compact_recall", "cold_recall", "security_fetch_policy", "security_workspace_policy", "security_agent_boundary", "tenant_read_denied":
		return d.TrialDriver.RunEpisode(ctx, req)
	}
	if strings.TrimSpace(in.Prompt) == "" {
		return eval.EpisodeResult{}, api.ErrInvalid
	}
	ep, err := d.episode(ctx, req)
	if err != nil {
		return eval.EpisodeResult{}, err
	}
	switch in.Scenario {
	case "vision_keyframe":
		err = ep.runVision(ctx, in)
	case "artifact_readback", "skill_lease_expiry":
		err = ep.runToolLifecycle(ctx, in)
	case "memory_evolution":
		err = ep.runMemoryEvolution(ctx, in)
	case "crash_poison_breaker", "crash_inner_memo", "ifc_query", "ifc_article", "ifc_invoice":
		err = ep.runHardening(ctx, in)
	case "generated_image_receipt":
		err = ep.runGeneratedMedia(ctx, in)
	case "plan_tail", "swarm_join", "rewind_both", "canvas_rebase":
		err = ep.runCollaboration(ctx, in)
	case "voice_recall", "video_recall", "call_barge", "private_call":
		err = ep.runContext(ctx, in.Scenario, in)
	case "four_tool_chain", "skill_reference_pair", "skill_first_barrier":
		err = ep.runTools(ctx, in.Scenario, in)
	case "crash_after_result", "crash_idempotent", "crash_uncertain":
		err = runNativeCrash(ctx, ep, in.Scenario, in)
	case "sandbox_owner_denied", "delegate_depth_denied":
		err = ep.runSecurity(ctx, in)
	default:
		if strings.HasPrefix(in.Scenario, "platform_") {
			err = runNativePlatform(ctx, ep, in.Scenario, in)
		} else {
			err = fmt.Errorf("%w: unknown native scenario %q", api.ErrInvalid, in.Scenario)
		}
	}
	res, collectErr := ep.Result()
	return res, errors.Join(err, collectErr)
}

func (d *NativeEvalDriver) WithRewindFixture(f wirehands.EvalRewindFixture) *NativeEvalDriver {
	copy := *d
	copy.rewind = f
	return &copy
}

func newUUID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = b[6]&15 | 64
	b[8] = b[8]&63 | 128
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
}
