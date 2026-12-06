package speculative

import (
	"math"
	"net/http"
	"sync"
	"testing"
	"time"
)

func TestBudgetWatermarks(t *testing.T) {
	var guard SpeculationBudgetGuard
	if !guard.Allow() {
		t.Fatal("unexpected pressure before a source is registered")
	}
	active, used := 4, int64(80)
	guard.SetWorkerLoad(func() (int, int) { return active, 5 })
	guard.SetComputerLoad(func() (int64, int64) { return used, 100 })
	if !guard.Allow() {
		t.Fatal("80% should still admit")
	}
	active++
	if guard.Allow() {
		t.Fatal("busy runtime admitted speculation")
	}
	active--
	used++
	if guard.Allow() {
		t.Fatal("busy computer admitted speculation")
	}
	used--
	if !guard.Allow() || !withinBudget(2, 3) || withinBudget(2, 2) || withinBudget(0, 0) ||
		withinBudget(7<<60, math.MaxInt64) || !withinBudget(6<<60, math.MaxInt64) {
		t.Fatal("incorrect admission after recovery or for large byte counters")
	}
}

func TestBudgetSearchPressureConcurrent(t *testing.T) {
	var guard SpeculationBudgetGuard
	guard.ObserveSearchStatus(http.StatusServiceUnavailable)
	if !guard.Allow() {
		t.Fatal("non-throttle was mistaken for rate limiting")
	}
	var wg sync.WaitGroup
	for range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			guard.SetWorkerLoad(func() (int, int) { return 1, 4 })
			guard.ObserveSearchStatus(http.StatusTooManyRequests)
			guard.ObserveSearchStatus(http.StatusOK)
			if guard.Allow() {
				t.Error("successful request masked a rate limit")
			}
		}()
	}
	wg.Wait()
	if remaining := time.Until(guard.searchUntil); remaining <= 0 || remaining > searchPressureWindow {
		t.Fatalf("unexpected cooldown %v", remaining)
	}
	guard.searchUntil = time.Now().Add(-time.Second)
	if !guard.Allow() {
		t.Fatal("expired pressure still shed work")
	}
}
