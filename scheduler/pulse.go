package scheduler

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
)

// Pulse advances due work on one writable primary. Concurrent replicas compete
// only for unlocked rows. The optional non-durable hint carries no authority.
type Pulse struct {
	DB                          *sql.DB
	BatchSize                   int
	WeaveIdleAfter              time.Duration
	MemoryConsolidationInterval time.Duration
	NotifyReady                 func(context.Context) error
}

type PulseStats struct {
	Fired, Thawed, Weaves, MemoryConsolidations, SwarmJoins, EvolutionObservations, EvolutionCycles int
	ManagedStreamsRetired                                                                           int
	NotifyFailed                                                                                    bool
}

type pulseResult int

const (
	noWork pulseResult = iota
	advanced
	queued
	observed
)

func (p Pulse) applyOne(ctx context.Context, apply func(context.Context, *sql.Tx) (pulseResult, error)) (pulseResult, error) {
	tx, err := p.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return noWork, err
	}
	defer tx.Rollback()
	result, err := apply(ctx, tx)
	if err != nil || result == noWork {
		return result, err
	}
	return result, tx.Commit()
}

// A transaction owns a single slot, timer or idle session. A failed source
// cannot roll back committed siblings or starve other sources on this tick.
func (p Pulse) Tick(ctx context.Context) (PulseStats, error) {
	var stats PulseStats
	if c, ok := traffic.FromContext(ctx); ok && c.Class == traffic.DrillShadow {
		return stats, api.ErrForbidden
	}
	if p.DB == nil || p.BatchSize < 0 || p.BatchSize > 1024 || p.WeaveIdleAfter < 0 || !validConsolidationInterval(p.MemoryConsolidationInterval) {
		return stats, errors.New("invalid scheduler pulse configuration")
	}
	if p.BatchSize == 0 {
		p.BatchSize = 16
	}
	if p.WeaveIdleAfter == 0 {
		p.WeaveIdleAfter = 10 * time.Minute
	}
	var failures []error
	for _, source := range []struct {
		apply    func(context.Context, *sql.Tx) (pulseResult, error)
		count    *int
		shedAt   defcon.Level
		disabled bool
	}{
		{p.thaw, &stats.Thawed, defcon.Normal, false},
		{p.fire, &stats.Fired, defcon.SafeReadonly, false},
		{p.weave, &stats.Weaves, defcon.ShedLuxury, false},
		{p.consolidate, &stats.MemoryConsolidations, defcon.CoreSurvival, p.MemoryConsolidationInterval == 0},
		{p.collectEvolution, &stats.EvolutionObservations, defcon.ShedLuxury, false},
		{p.scheduleEvolution, &stats.EvolutionCycles, defcon.ShedLuxury, false},
		{p.scheduleBusinessEvolution, &stats.EvolutionCycles, defcon.ShedLuxury, false},
		{p.retireManagedStream, &stats.ManagedStreamsRetired, defcon.SafeReadonly, false},
	} {
		if source.disabled {
			continue
		}
		for range p.BatchSize {
			if source.shedAt != defcon.Normal && defcon.Current() >= source.shedAt {
				break
			}
			result, err := p.applyOne(ctx, source.apply)
			if err != nil {
				failures = append(failures, err)
				break
			}
			if result == noWork {
				break
			}
			if result == queued || result == observed {
				*source.count++
			}
		}
		if ctx.Err() != nil {
			break
		}
	}
	if ctx.Err() == nil {
		err := p.DB.QueryRowContext(ctx, "SELECT lamp_expire_swarms($1)", p.BatchSize).Scan(&stats.SwarmJoins)
		if err != nil {
			failures = append(failures, err)
		}
	}
	if stats.Fired+stats.Thawed+stats.Weaves+stats.MemoryConsolidations+stats.SwarmJoins > 0 && p.NotifyReady != nil {
		notify, cancel := context.WithTimeout(ctx, time.Second)
		stats.NotifyFailed = p.NotifyReady(notify) != nil
		cancel()
	}
	return stats, errors.Join(failures...)
}
