package scheduler

import "context"

type speculationKey struct{}

// WithSpeculation narrows admission only. A normal lease or desktop can still
// use the available resources when the node is shedding background work.
func WithSpeculation(ctx context.Context) context.Context {
	return context.WithValue(ctx, speculationKey{}, true)
}
func speculative(ctx context.Context) bool { return ctx.Value(speculationKey{}) == true }

// Use the same integer floor in the snapshot and the conditional UPDATE.
// Subtractions avoid multiplying large byte counters by percentages.
const speculativeHeadroom = "(NOT memory_pressure AND memory_capacity - memory_capacity/5 - CASE WHEN memory_capacity%5=0 THEN 0 ELSE 1 END - other_memory >= reserved_memory)"

func (n NodeStatus) shedSpeculation() bool {
	cap := n.Capacity.MemoryBytes
	return n.MemoryPressure || cap-cap/5-(cap%5+4)/5-n.OtherUsed.MemoryBytes < n.Reserved.MemoryBytes
}
