package arena

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"sync"

	evo "github.com/lamp-agent/lampos/api/evolution"
)

type measurements struct {
	targeted, holdout, anchor receipt
	failures                  []string
}
type baselineEntry struct {
	ready  chan struct{}
	result measurements
}

// Keep complete baseline measurements for a bounded number of campaigns
// so sibling candidates and succeeding generations share the exact
// same sample. No prompts, answers or model outputs are retained here.
type baselines struct {
	mu      sync.Mutex
	entries map[[32]byte]*baselineEntry
}

// Never use a score's label to decide how to run a trial. The deployment
// injects the policy, and only suites with tool fixtures depend on it.
func toolReplay(q evo.ArenaRequest) string {
	if q.AgentSuite.HasToolFixtures() {
		return string(q.ToolReplayPolicy)
	}
	return ""
}

func (b *baselines) get(ctx context.Context, q evo.ArenaRequest, run func() measurements) (measurements, error) {
	if q.CampaignID == "" {
		return run(), ctx.Err()
	}
	hash := sha256.New()
	if err := json.NewEncoder(hash).Encode([]any{q.CampaignID, q.Owner, q.AgentID, q.BaselineVersion, q.Baseline, q.Cases, q.AgentSuite, partitionName(q.TrainingPartition), toolReplay(q), q.FeedbackGate}); err != nil {
		return measurements{}, err
	}
	var key [32]byte
	copy(key[:], hash.Sum(nil))
	b.mu.Lock()
	if entry := b.entries[key]; entry != nil {
		b.mu.Unlock()
		select {
		case <-entry.ready:
			return entry.result, ctx.Err()
		case <-ctx.Done():
			return measurements{}, ctx.Err()
		}
	}
	if b.entries == nil {
		b.entries = make(map[[32]byte]*baselineEntry)
	}
	if len(b.entries) >= 64 {
		for old, entry := range b.entries {
			select {
			case <-entry.ready:
				delete(b.entries, old)
			default:
				continue
			}
			break
		}
		if len(b.entries) >= 64 {
			b.mu.Unlock()
			return run(), ctx.Err()
		}
	}
	entry := &baselineEntry{ready: make(chan struct{})}
	b.entries[key] = entry
	b.mu.Unlock()

	result := run()
	b.mu.Lock()
	entry.result = result
	if len(result.failures) != 0 || ctx.Err() != nil {
		delete(b.entries, key)
	}
	close(entry.ready)
	b.mu.Unlock()
	return result, ctx.Err()
}
