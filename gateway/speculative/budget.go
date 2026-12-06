package speculative

import (
	"net/http"
	"sync"
	"time"
)

const searchPressureWindow = 30 * time.Second

// SpeculationBudgetGuard gates only optional work. It is scoped to a Runtime,
// shared by all users, and never queues a request behind a busy worker.
// Load callbacks must read local counters without I/O.
type SpeculationBudgetGuard struct {
	mu          sync.RWMutex
	workers     func() (int, int)
	computer    func() (int64, int64)
	searchUntil time.Time
}

func (g *SpeculationBudgetGuard) SetWorkerLoad(load func() (active, capacity int)) {
	g.mu.Lock()
	g.workers = load
	g.mu.Unlock()
}

func (g *SpeculationBudgetGuard) SetComputerLoad(load func() (used, total int64)) {
	g.mu.Lock()
	g.computer = load
	g.mu.Unlock()
}

// A nonzero 429 rate in the trailing window is enough to shed speculation.
// Observe each response so later successful committed work cannot mask pressure.
func (g *SpeculationBudgetGuard) ObserveSearchStatus(status int) {
	if status == http.StatusTooManyRequests {
		g.mu.Lock()
		g.searchUntil = time.Now().Add(searchPressureWindow)
		g.mu.Unlock()
	}
}

func (g *SpeculationBudgetGuard) Allow() bool {
	g.mu.RLock()
	workers, computer, until := g.workers, g.computer, g.searchUntil
	g.mu.RUnlock()
	if !until.IsZero() && time.Now().Before(until) {
		return false
	}
	if workers != nil {
		active, capacity := workers()
		if !withinBudget(int64(active), int64(capacity)) {
			return false
		}
	}
	return computer == nil || withinBudget(computer())
}

// Exactly 80% is allowed. Divide before multiplying to avoid overflow on
// large byte counters. A configured source with no capacity fails closed.
func withinBudget(used, total int64) bool {
	return total > 0 && used >= 0 && used <= (total/5)*4+(total%5)*4/5
}
