package engine

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"strconv"
	"time"

	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
)

// ContinuationCipher is supplied by Runtime. It must authenticate the exact
// associated data and return a fresh plaintext buffer that the caller clears.
type ContinuationCipher interface {
	Seal(ctx context.Context, aad, plain []byte) ([]byte, error)
	Open(ctx context.Context, aad, encoded []byte) ([]byte, error)
}

// Replay is optional, short-lived and bounded independently of public history.
// The latest sealed suffix travels atomically with the run's tool proposals.
const (
	maxContinuationChain = 32
	maxSealedBytes       = 1 << 20
	continuationLifetime = time.Hour
)

type sealedContinuation struct {
	ModelStep int    `json:"step"`
	Epoch     uint64 `json:"epoch"`
	Expires   int64  `json:"expires"`
	Body      []byte `json:"data"`
}

// A continuation can encode information previously recalled by the model.
// A changed owner generation invalidates even a still-live encrypted batch.
func (h *DynamicHarness) replayMemoryGeneration(ctx context.Context, session harness.Session) (uint64, bool) {
	memory := h.sessionMemory(session)
	if memory == nil || session.Topology == "GROUP" {
		return 0, true
	}
	reader, ok := memory.(store.MemoryGenerationReader)
	if !ok {
		return 0, false
	}
	generation, err := reader.MemoryGeneration(ctx, session)
	return generation, err == nil
}

func (s *runStep) replayAAD(entry sealedContinuation) []byte {
	// Use the producing epoch, not the current claim. A legitimate takeover
	// must be able to reopen the prior fenced commit, never a future claim.
	owner := s.run.Owner
	data, _ := json.Marshal([]any{
		"lamp/reasoning/v1", owner.TenantID, owner.UserID, s.run.DotID,
		s.session.ID, s.session.LineageRevision, s.session.AppID,
		s.session.AgentID, s.c.AgentVersion, s.run.ID, s.c.OriginSeq,
		s.replayGeneration, entry.ModelStep, entry.Epoch, entry.Expires,
	})
	return data
}

func (s *runStep) replayChain(now int64) []sealedContinuation {
	raw := s.c.OpaqueReasoning
	if s.c.Version != checkpointVersion || len(raw) == 0 || len(raw) > maxSealedBytes {
		return nil
	}
	var chain []sealedContinuation
	if json.Unmarshal(raw, &chain) != nil || len(chain) > maxContinuationChain {
		return nil
	}
	var last, skip int
	for i, item := range chain {
		if item.ModelStep <= last || item.ModelStep >= s.c.ModelStep ||
			item.Epoch == 0 || item.Epoch > s.run.LeaseEpoch || len(item.Body) == 0 {
			return nil
		}
		last = item.ModelStep
		if item.Expires <= now {
			skip = i + 1
		}
	}
	return chain[skip:]
}

func (s *runStep) openContinuations(ctx context.Context) map[string]*providers.Continuation {
	cipher := s.h.cfg.Continuations
	if !s.replayAllowed || cipher == nil || len(s.c.OpaqueReasoning) == 0 {
		return nil
	}
	chain := s.replayChain(time.Now().Unix())
	opened := make(map[string]*providers.Continuation, len(chain))
	for _, item := range chain {
		raw, err := cipher.Open(ctx, s.replayAAD(item), item.Body)
		if err != nil {
			// A lost key or changed lineage never re-executes the original
			// tools. Continue with already authorized receipts alone.
			s.c.OpaqueReasoning = nil
			return nil
		}
		value, err := providers.ParseContinuation(raw)
		clear(raw)
		if err != nil {
			s.c.OpaqueReasoning = nil
			return nil
		}
		id := dispatchID("tool-batch", s.run.ID, strconv.Itoa(item.ModelStep))
		opened[id] = value
	}
	return opened
}

func (s *runStep) rememberContinuation(ctx context.Context, continuation *providers.Continuation) {
	cipher := s.h.cfg.Continuations
	if !s.replayAllowed || s.c.Version != checkpointVersion || cipher == nil || continuation == nil {
		s.c.OpaqueReasoning = nil
		return
	}
	now := time.Now()
	chain := s.replayChain(now.Unix())
	s.c.OpaqueReasoning = nil
	plain, err := continuation.MarshalBinary()
	if err != nil || len(plain) == 0 || len(plain) > providers.MaxContinuationBytes {
		return
	}
	defer clear(plain)
	entry := sealedContinuation{ModelStep: s.c.ModelStep, Epoch: s.run.LeaseEpoch, Expires: now.Add(continuationLifetime).Unix()}
	entry.Body, err = cipher.Seal(ctx, s.replayAAD(entry), plain)
	if err != nil || len(entry.Body) == 0 || len(entry.Body) > maxSealedBytes {
		return
	}
	chain = append(chain, entry)
	// Bound a full chain before encoding it once. Each entry reserves 128
	// bytes for field names, integer values and JSON delimiters.
	start, available := len(chain), maxSealedBytes-2
	for start > 0 && len(chain)-start < maxContinuationChain {
		available -= base64.StdEncoding.EncodedLen(len(chain[start-1].Body)) + 128
		if available < 0 {
			break
		}
		start--
	}
	if start < len(chain) {
		raw, err := json.Marshal(chain[start:])
		if err == nil && len(raw) <= maxSealedBytes {
			s.c.OpaqueReasoning = raw
		}
	}
}
