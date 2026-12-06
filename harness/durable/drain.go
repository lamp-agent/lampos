package durable

import (
	"context"
	"sync"
	"time"
)

// DrainCoordinator stops new admissions immediately. A step admitted before
// BeginDrain owns its slot through its final database checkpoint.
type DrainCoordinator struct {
	mu      sync.Mutex
	active  int
	since   time.Time
	stopped context.Context
	stop    context.CancelFunc
}

func NewDrainCoordinator() *DrainCoordinator {
	ctx, cancel := context.WithCancel(context.Background())
	return &DrainCoordinator{stopped: ctx, stop: cancel}
}

func (d *DrainCoordinator) BeginDrain() {
	d.mu.Lock()
	if d.since.IsZero() {
		d.since = time.Now()
		d.stop()
	}
	d.mu.Unlock()
}

func (d *DrainCoordinator) deadline(timeout time.Duration) time.Time {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.since.Add(timeout)
}

func (d *DrainCoordinator) Draining() bool { return d.stopped.Err() != nil }

func (d *DrainCoordinator) ActiveSteps() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.active
}

func (d *DrainCoordinator) beginStep() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.Draining() {
		return false
	}
	d.active++
	return true
}

func (d *DrainCoordinator) endStep() {
	d.mu.Lock()
	d.active--
	d.mu.Unlock()
}
