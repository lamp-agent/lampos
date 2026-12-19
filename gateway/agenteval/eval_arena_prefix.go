package agenteval

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers"
)

// This offline provider uses a byte vocabulary. It bills one token per input
// byte and reuses a prefix only after receiving the identical bytes in this trial.
type prefixFixture struct {
	providers.Loopback
	cache map[[32]byte]int64
}

func evalPrefix(q providers.ChatRequest) ([]byte, []byte, error) {
	if len(q.Messages) == 0 || q.Messages[0].Role != api.System || !q.Messages[0].CacheBreakpoint {
		return nil, nil, errors.New("stable system prefix absent from model input")
	}
	prefix, err := json.Marshal(struct {
		Model        string
		Instructions providers.Message
		Tools        []providers.ToolDefinition
	}{q.Model, q.Messages[0], q.Tools})
	if err != nil {
		return nil, nil, err
	}
	tail, err := json.Marshal(q.Messages[1:])
	return prefix, tail, err
}
func (p *prefixFixture) Stream(ctx context.Context, q providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	prefix, tail, err := evalPrefix(q)
	if err != nil {
		return err
	}
	key := sha256.Sum256(prefix)
	hits := p.cache[key]
	p.cache[key] = int64(len(prefix))
	input := int64(len(prefix) + len(tail))
	const text = "Ready."
	return emit(providers.ChatDelta{Text: text, FinishReason: "stop", Usage: &providers.Usage{InputTokens: input, OutputTokens: int64(len(text)), TotalTokens: input + int64(len(text)), CachedPromptTokens: hits, ReportedZeroCacheHits: hits == 0}})
}
func (e *EvalTrial[P]) runPrefix(ctx context.Context, in TrialInput) error {
	var prefixes, tails [][32]byte
	e.OnRequest = func(q providers.ChatRequest) {
		prefix, tail, err := evalPrefix(q)
		if err == nil {
			prefixes = append(prefixes, sha256.Sum256(prefix))
			tails = append(tails, sha256.Sum256(tail))
		}
	}
	if err := e.Open(ctx, &prefixFixture{cache: make(map[[32]byte]int64)}, nil); err != nil {
		return err
	}
	if e.Options.Chat == nil {
		e.Observe("fixture.usage", map[string]string{"tokenizer": "utf8-byte", "cache": "per-trial exact static prefix"})
	}
	if err := e.Turn(ctx, in.Prompt); err != nil {
		return err
	}
	if err := e.Turn(ctx, in.Value); err != nil {
		return err
	}
	e.Output = map[string]bool{"stable_prefix": len(prefixes) == 2 && prefixes[0] == prefixes[1], "distinct_suffix": len(tails) == 2 && tails[0] != tails[1]}
	return nil
}
