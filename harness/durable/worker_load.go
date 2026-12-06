package durable

// WorkerLoad counts claims that have not yet unwound, including workers
// between steps. An idle poll of the lease store never counts as a worker.
func (s *Scheduler) WorkerLoad() (active, capacity int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.leases), s.cfg.MaxWorkers
}
