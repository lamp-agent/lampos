package agenteval

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/providers"
)

type reviewerContextKey struct{}

// WithReviewer records the worker identity only within an isolated trial.
func WithReviewer(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, reviewerContextKey{}, id)
}

type ReviewerActivity struct {
	mu                        sync.Mutex
	expected, active, peak    int
	ids                       map[string]struct{}
	allStarted                chan struct{}
	first, last               time.Time
	elapsed                   time.Duration
	serviceIDs                map[string]struct{}
	serviceCalls              int
	firstService, lastService time.Time
}

func NewReviewerActivity(n int) *ReviewerActivity {
	return &ReviewerActivity{expected: n, ids: make(map[string]struct{}), serviceIDs: make(map[string]struct{}), allStarted: make(chan struct{})}
}

func (a *ReviewerActivity) begin(id string) func() {
	a.mu.Lock()
	started := time.Now()
	if a.first.IsZero() {
		a.first = started
	}
	a.active++
	a.peak = max(a.peak, a.active)
	if _, seen := a.ids[id]; !seen {
		a.ids[id] = struct{}{}
		if len(a.ids) == a.expected {
			close(a.allStarted)
		}
	}
	a.mu.Unlock()
	return func() {
		a.mu.Lock()
		defer a.mu.Unlock()
		a.last = time.Now()
		a.active--
		a.elapsed += a.last.Sub(started)
	}
}

// The deterministic provider waits for all readers at its actual model-call
// boundary. Configured providers run normally; the wrapper measures their
// actual in-flight requests. A serialized executor cannot pass this fixture.
func (a *ReviewerActivity) FixtureBarrier(ctx context.Context) error {
	timer := time.NewTimer(3 * time.Second)
	defer timer.Stop()
	select {
	case <-a.allStarted:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return errors.New("four reviewer model calls did not overlap")
	}
}
func (a *ReviewerActivity) Metrics() (peak, workers int, overlap float64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if d := a.last.Sub(a.first); d > 0 {
		overlap = float64(a.elapsed) / float64(d)
	}
	return a.peak, len(a.ids), overlap
}

func (a *ReviewerActivity) FixtureService(ctx context.Context) error {
	start := time.Now()
	if err := FixtureReviewWork(ctx); err != nil {
		return err
	}
	end := time.Now()
	id, _ := ctx.Value(reviewerContextKey{}).(string)
	a.mu.Lock()
	defer a.mu.Unlock()
	a.serviceCalls++
	if id != "" {
		a.serviceIDs[id] = struct{}{}
	}
	if a.firstService.IsZero() || start.Before(a.firstService) {
		a.firstService = start
	}
	if end.After(a.lastService) {
		a.lastService = end
	}
	return nil
}

// Only compare equivalent work: one completed service call per reviewer.
// The interval excludes admission, PostgreSQL commits and barrier waiting.
func (a *ReviewerActivity) ParallelService() time.Duration {
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.serviceIDs) != a.expected || a.serviceCalls != a.expected {
		return 0
	}
	return a.lastService.Sub(a.firstService)
}

func (a *ReviewerActivity) Model(provider providers.ChatProvider, replaying bool) providers.ChatProvider {
	return reviewerModel{provider, a, replaying}
}

type reviewerModel struct {
	providers.ChatProvider
	activity  *ReviewerActivity
	replaying bool
}

func (m reviewerModel) Stream(ctx context.Context, q providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	if id, _ := ctx.Value(reviewerContextKey{}).(string); id != "" {
		defer m.activity.begin(id)()
		// Instant cassette hits must still exercise the simultaneous worker
		// schedule; this synchronization does not simulate model latency.
		if m.replaying {
			if err := m.activity.FixtureBarrier(ctx); err != nil {
				return err
			}
		}
	}
	return m.ChatProvider.Stream(ctx, q, emit)
}

// The serial control runs exactly the same deterministic service work as each
// reviewer, without model credits or dependence on an external service.
func FixtureReviewWork(ctx context.Context) error {
	timer := time.NewTimer(12 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
