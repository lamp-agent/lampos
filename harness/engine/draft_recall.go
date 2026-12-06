package engine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/ownerkeys"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

const (
	draftRecallTTL  = 30 * time.Second
	maxDraftRecalls = 256
	maxRecallTokens = 128
)

// A single replaceable draft per authorization scope keeps abandoned
// keystrokes bounded. Only the digest, token fingerprints and lexical IDs
// can cross a process boundary. Literal-store facts stay local.
type draftRecall struct {
	Scope      string
	Generation uint64
	Tokens     []string
	LexicalIDs []string
	Expires    time.Time
	projected  memoryProjection
}

type lexicalRanker interface {
	PrefetchLexical(context.Context, harness.Session, bool, string) ([]string, error)
}

type recallSlot struct {
	entry    *draftRecall
	timer    *time.Timer
	sequence uint64
}

type draftRecallCache struct {
	mu       sync.Mutex
	entries  map[string]recallSlot
	sequence uint64
	closed   bool
}

func (c *draftRecallCache) put(r *draftRecall) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || !time.Now().Before(r.Expires) {
		return
	}
	if c.entries == nil {
		c.entries = make(map[string]recallSlot)
	}
	if old, ok := c.entries[r.Scope]; ok {
		if old.entry.Generation > r.Generation || old.entry.Generation == r.Generation && old.entry.Expires.After(r.Expires) {
			return
		}
		old.timer.Stop()
	} else if len(c.entries) >= maxDraftRecalls {
		// Expiry ranks first, including entries restored from another replica.
		// Clock precision can give distinct admissions the same expiry.
		var oldest recallSlot
		for _, item := range c.entries {
			if oldest.entry == nil || item.entry.Expires.Before(oldest.entry.Expires) ||
				(item.entry.Expires.Equal(oldest.entry.Expires) && item.sequence < oldest.sequence) {
				oldest = item
			}
		}
		oldest.timer.Stop()
		delete(c.entries, oldest.entry.Scope)
	}
	c.sequence++
	sequence := c.sequence
	timer := time.AfterFunc(time.Until(r.Expires), func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if slot, ok := c.entries[r.Scope]; ok && slot.sequence == sequence {
			delete(c.entries, r.Scope)
		}
	})
	c.entries[r.Scope] = recallSlot{entry: r, timer: timer, sequence: sequence}
}

func (c *draftRecallCache) get(key string) *draftRecall {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.entries[key].entry
}

func (c *draftRecallCache) clear() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	for _, slot := range c.entries {
		slot.timer.Stop()
	}
	clear(c.entries)
}

func recallScope(s harness.Session, p HarnessProfile) string {
	raw, _ := json.Marshal([]any{s.Owner.TenantID, s.Owner.UserID, s.DotID, s.AgentID, s.ID, s.AppID,
		s.LineageRevision, p.AgentVersion, p.authorizationVersion, p.MemoryPolicy, p.MaxContextTokens})
	sum := sha256.Sum256(raw)
	return ownerkeys.MemoryRecall(s.Owner, hex.EncodeToString(sum[:]))
}

// Compare the full normalized draft, not just the four search terms used by
// the context projection. A bounded set of Han bigrams also works without
// word separators. Decline excessively long inputs instead of prefix matching.
func recallTokens(scope, text string) []string {
	if len(text) > 8192 || !utf8.ValidString(text) {
		return nil
	}
	seen := make(map[string]struct{})
	for _, word := range memory.LexicalTerms(text) {
		seen[word] = struct{}{}
		if len(seen) > maxRecallTokens {
			return nil
		}
	}
	out := make([]string, 0, len(seen))
	for token := range seen {
		sum := sha256.Sum256([]byte(scope + "\x00" + token))
		out = append(out, hex.EncodeToString(sum[:16]))
	}
	slices.Sort(out)
	return out
}

func similarRecall(a, b []string) bool {
	if len(a) == 0 || len(b) == 0 || len(a) > maxRecallTokens || len(b) > maxRecallTokens {
		return false
	}
	common := 0
	for i, j := 0, 0; i < len(a) && j < len(b); {
		switch {
		case a[i] == b[j]:
			common++
			i++
			j++
		case a[i] < b[j]:
			i++
		default:
			j++
		}
	}
	return common*10 >= 7*(len(a)+len(b)-common)
}

func (r *draftRecall) current(ctx context.Context, m harness.AgentMemoryStore, s harness.Session) bool {
	reader, ok := m.(store.MemoryGenerationReader)
	if !ok || !time.Now().Before(r.Expires) {
		return false
	}
	gen, err := reader.MemoryGeneration(ctx, s)
	return err == nil && gen == r.Generation && time.Now().Before(r.Expires)
}

func recallAllowed(ctx context.Context, s harness.Session, p HarnessProfile) bool {
	if s.AppID != "" || strings.HasPrefix(s.Owner.TenantID, "app.") || s.Topology == "GROUP" {
		return false
	}
	if actor, ok := api.InitiatingParticipant(ctx); ok && (actor.ActorType != "HUMAN" || actor.ActorID != s.Owner.UserID) {
		return false
	}
	return p.AgentID == s.AgentID && p.AgentVersion == s.AgentVersion && canReadMemory(p) &&
		(p.grants("search_memory") || p.grants("memory_search"))
}

// PrewarmMemory performs no inference, quota reservation or event writes.
// The gateway supplies a bounded background context after its debounce and
// pressure checks. Reload the session and its delegated ceiling here.
func (h *DynamicHarness) PrewarmMemory(ctx context.Context, owner api.Scope, sessionID, draft string) (bool, error) {
	if err := traffic.RequireLive(ctx, owner.TenantID, owner.UserID); err != nil {
		return false, err
	}
	if defcon.Current() >= defcon.ShedLuxury || h.cfg.Memory == nil || h.cfg.MemoryForSession != nil || len(draft) > 8192 || strings.TrimSpace(draft) == "" {
		return false, nil
	}
	s, err := h.cfg.Store.Get(ctx, owner, sessionID)
	if err != nil {
		return false, err
	}
	if s.Owner != owner || s.ID != sessionID {
		return false, api.ErrForbidden
	}
	p, _, err := h.sessionProfile(ctx, s, RunOverrides{SkillNames: []string{}})
	if err != nil || !recallAllowed(ctx, s, p) {
		return false, err
	}
	allowed, err := h.personalMemoryAllowed(ctx, s)
	if err != nil || !allowed {
		return false, err
	}
	reader, ok := h.cfg.Memory.(store.MemoryGenerationReader)
	if !ok {
		return false, nil
	}
	terms := callMemoryTerms([]string{draft})
	scope := recallScope(s, p)
	tokens := recallTokens(scope, draft)
	if len(terms) == 0 || len(tokens) == 0 {
		return false, nil
	}
	gen, err := reader.MemoryGeneration(ctx, s)
	if err != nil {
		return false, err
	}
	entry := &draftRecall{Scope: scope, Generation: gen, Tokens: tokens, Expires: time.Now().Add(draftRecallTTL)}
	if ranker, ok := h.cfg.TemporalMemory.(lexicalRanker); ok {
		entry.LexicalIDs, err = ranker.PrefetchLexical(ctx, s, p.MemoryPolicy == registry.GlobalAndAgent, strings.Join(terms, " "))
		if entry.LexicalIDs == nil || len(entry.LexicalIDs) > 100 {
			return false, err
		}
	} else {
		// A custom backend without a separate lexical branch cannot safely
		// precompute an inference-dependent search.
		if h.cfg.TemporalMemory != nil && h.cfg.MemoryEmbedding != nil {
			return false, nil
		}
		entry.projected, err = h.relevantFacts(ctx, s, p, []string{draft}, nil, true)
	}
	if err != nil || !entry.current(ctx, h.cfg.Memory, s) {
		return false, err
	}
	if err = h.checkAgentRevision(ctx, s, p); err != nil {
		return false, err
	}
	h.recallCache.put(entry)
	if shared, ok := h.cfg.Memory.(store.MemoryRankCache); ok && entry.LexicalIDs != nil {
		data, _ := json.Marshal(entry)
		shared.StoreMemoryRanks(ctx, scope, data, time.Until(entry.Expires))
	}
	return true, nil
}

var rankID = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

func (h *DynamicHarness) lookupDraftRecall(ctx context.Context, s harness.Session, p HarnessProfile, text string) *draftRecall {
	if traffic.RequireLive(ctx, s.Owner.TenantID, s.Owner.UserID) != nil {
		return nil
	}
	if !p.enabled(api.MiddlewareSpeculation) || h.cfg.MemoryForSession != nil || !recallAllowed(ctx, s, p) {
		return nil
	}
	scope := recallScope(s, p)
	r := h.recallCache.get(scope)
	shared, canShare := h.cfg.Memory.(store.MemoryRankCache)
	_, canMerge := h.cfg.TemporalMemory.(lexicalRanker)
	if r == nil && (!canShare || !canMerge) {
		return nil
	}
	tokens := recallTokens(scope, text)
	if len(tokens) == 0 {
		return nil
	}
	if r != nil && (!similarRecall(r.Tokens, tokens) || !r.current(ctx, h.cfg.Memory, s)) {
		// Another runtime may have received a newer draft.
		r = nil
	}
	if r == nil {
		if !canShare || !canMerge {
			return nil
		}
		// A cold or unavailable cache must not hold up the foreground turn.
		probe, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
		data := shared.LoadMemoryRanks(probe, scope)
		cancel()
		if len(data) == 0 || json.Unmarshal(data, &r) != nil || r == nil || r.Scope != scope || r.LexicalIDs == nil ||
			len(r.LexicalIDs) > 100 || time.Until(r.Expires) > draftRecallTTL || slices.ContainsFunc(r.LexicalIDs, func(id string) bool { return !rankID.MatchString(id) }) ||
			!similarRecall(r.Tokens, tokens) || !r.current(ctx, h.cfg.Memory, s) {
			return nil
		}
		h.recallCache.put(r)
	}
	if h.checkAgentRevision(ctx, s, p) != nil {
		return nil
	}
	if r.LexicalIDs == nil {
		recordRecallHit(ctx)
	}
	return r
}

func recordRecallHit(ctx context.Context) {
	trace.SpanFromContext(ctx).SetAttributes(attribute.Bool("lamp.memory.speculative_recall", true))
}
