package engine

// WorkerLoad reports the local execution pool without querying storage.
// During drain, advertise no spare capacity for optional work.
func (h *DynamicHarness) WorkerLoad() (active, capacity int) {
	if h.ctx.Err() != nil || h.scheduler != nil && h.scheduler.Draining() {
		return 0, 0
	}
	if h.scheduler != nil {
		return h.scheduler.WorkerLoad()
	}
	return len(h.slots), cap(h.slots)
}
