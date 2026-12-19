package scheduler

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/pkg/lifecycle"
	"github.com/lamp-agent/lampos/pkg/outbox"
	"github.com/lamp-agent/lampos/pkg/pgpool"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"github.com/redis/go-redis/v9"
)

const ReadyChannel = "lamp:runs:ready"

type Settings struct {
	ReadyTransport              string             `yaml:"ready_transport"`
	ReadyShards                 int                `yaml:"ready_shards"`
	MediaRuntimeURL             string             `yaml:"media_runtime_url"`
	Listen                      string             `yaml:"listen"`
	PollInterval                time.Duration      `yaml:"poll_interval"`
	BatchSize                   int                `yaml:"batch_size"`
	WeaveIdleAfter              time.Duration      `yaml:"memory_weave_idle_after"`
	MemoryConsolidationInterval time.Duration      `yaml:"memory_consolidation_interval"`
	OutboxAttempts              int                `yaml:"outbox_max_attempts"`
	StreamSigningKeys           []pulse.SigningKey `yaml:"stream_signing_keys"`
}

func (s *Settings) defaults() error {
	if err := s.readyDefaults(); err != nil {
		return err
	}
	if s.Listen == "" {
		s.Listen = "127.0.0.1:8093"
	}
	if s.PollInterval == 0 {
		s.PollInterval = time.Second
	}
	if s.BatchSize == 0 {
		s.BatchSize = 32
	}
	if s.WeaveIdleAfter == 0 {
		s.WeaveIdleAfter = 10 * time.Minute
	}
	if s.OutboxAttempts == 0 {
		s.OutboxAttempts = 8
	}
	if s.PollInterval < time.Millisecond || s.PollInterval > time.Hour || s.BatchSize < 1 || s.BatchSize > 1024 || s.WeaveIdleAfter < time.Millisecond || !validConsolidationInterval(s.MemoryConsolidationInterval) || s.OutboxAttempts < 1 || s.OutboxAttempts > 100 {
		return errors.New("invalid scheduler settings")
	}
	return nil
}

type Host struct {
	erasure    *erasureWorker
	mediaPoll  func(context.Context) (bool, error)
	Control    *Store
	pulse      Pulse
	dispatch   *outbox.OutboxDispatcher
	interval   time.Duration
	log        *slog.Logger
	ready      atomic.Bool
	localReady atomic.Pointer[func()]

	ticks, failures, fired, thawed, weaves, joins, lostHints atomic.Uint64
	memoryConsolidations                                     atomic.Uint64
	evolutionObservations, evolutionCycles                   atomic.Uint64
	managedStreamsRetired                                    atomic.Uint64
}

func Open(ctx context.Context, db *sql.DB, cache *redis.Client, cfg Settings, logger *slog.Logger) (*Host, error) {
	return OpenWithPlugins(ctx, db, cache, cfg, logger, nil)
}

func OpenWithPlugins(ctx context.Context, db *sql.DB, cache *redis.Client, cfg Settings, logger *slog.Logger, register PluginRegistration) (*Host, error) {
	if err := cfg.defaults(); err != nil {
		return nil, err
	}
	if db == nil || cache == nil {
		return nil, errors.New("scheduler requires PostgreSQL and Valkey")
	}
	h, err := openHost(ctx, db, cache, cfg, logger, register)
	if err != nil {
		return nil, err
	}
	ready, err := NewReadyBus(cache, cfg)
	if err != nil {
		_ = h.Close()
		return nil, err
	}
	h.pulse.NotifyReady = ready.publish
	return h, nil
}

// OpenEmbedded lets a co-located runtime receive wakeups without Valkey.
func OpenEmbedded(ctx context.Context, db *sql.DB, cache *redis.Client, cfg Settings, logger *slog.Logger) (*Host, error) {
	if cache != nil {
		return Open(ctx, db, cache, cfg, logger)
	}
	if db == nil {
		return nil, errors.New("embedded scheduler requires PostgreSQL")
	}
	if err := cfg.defaults(); err != nil {
		return nil, err
	}
	h, err := openHost(ctx, db, nil, cfg, logger, nil)
	if err != nil {
		return nil, err
	}
	h.pulse.NotifyReady = h.notifyLocalReady
	return h, nil
}

// SetLocalReady may be called after Run starts. Earlier commits remain
// discoverable through the runtime's normal SQL polling.
func (h *Host) SetLocalReady(wake func()) {
	if h != nil && wake != nil {
		h.localReady.Store(&wake)
	}
}

func (h *Host) notifyLocalReady(context.Context) error {
	if fn := h.localReady.Load(); fn != nil {
		(*fn)()
	}
	return nil
}

func openHost(ctx context.Context, db *sql.DB, cache *redis.Client, cfg Settings, logger *slog.Logger, register PluginRegistration) (*Host, error) {
	key, err := pulse.NewSigningKeyResolver(cfg.StreamSigningKeys, os.Getenv)
	if err != nil {
		return nil, err
	}
	if logger == nil {
		logger = slog.Default()
	}
	q := outbox.Postgres{DB: db}
	dispatcher, err := outbox.New(q, q.WebhookDestination, nil, outbox.Config{MaxAttempts: cfg.OutboxAttempts}, logger)
	if err != nil {
		return nil, err
	}
	probe, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := lifecycle.CheckSchema(probe, db, "postgres"); err != nil {
		return nil, err
	}
	var ok bool
	err = db.QueryRowContext(probe, `SELECT to_regprocedure('lamp_expire_swarms(integer)') IS NOT NULL
		AND to_regclass('trigger_firings') IS NOT NULL AND to_regclass('pending_media_jobs') IS NOT NULL
		AND to_regclass('evolution_observation_inbox') IS NOT NULL
		AND to_regprocedure('lamp_enqueue_evolution_cycle(text,uuid,text,text,boolean)') IS NOT NULL
		AND to_regclass('a2a_push_configs') IS NOT NULL AND to_regclass('interop_tasks') IS NOT NULL
		AND to_regclass('extension_packages') IS NOT NULL AND to_regclass('plugin_process_health') IS NOT NULL
		AND EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid=to_regclass('outbox_events')
			AND attname='a2a_push_id' AND NOT attisdropped)
		AND EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid=to_regclass('agent_runs')
			AND tgname='run_a2a_push' AND tgenabled IN ('O','A'))
		AND to_regclass('outbox_events') IS NOT NULL AND EXISTS (
			SELECT 1 FROM pg_trigger WHERE tgrelid=to_regclass('agent_runs')
			AND tgname='run_outbox' AND tgenabled IN ('O','A'))
		AND EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid=to_regclass('outbox_events')
			AND tgname='bind_outbox_trace' AND tgenabled IN ('O','A'))`).Scan(&ok)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, errors.New("scheduler requires the complete PostgreSQL schema")
	}
	erasure, err := openErasure(ctx, db, cache)
	if err != nil {
		return nil, err
	}
	r, err := newAdapters(ctx, register)
	if err != nil {
		_ = erasure.close()
		return nil, err
	}
	p := Pulse{DB: db, BatchSize: cfg.BatchSize, WeaveIdleAfter: cfg.WeaveIdleAfter, MemoryConsolidationInterval: cfg.MemoryConsolidationInterval}
	return &Host{erasure: erasure, Control: &Store{DB: db, Keys: key, Adapters: r}, pulse: p, dispatch: dispatcher, interval: cfg.PollInterval, log: logger}, nil
}

func (h *Host) Run(ctx context.Context, postgresDSN string) {
	var workers sync.WaitGroup
	workers.Add(1)
	go func() { defer workers.Done(); h.publishAdapters(ctx) }()
	workers.Add(1)
	go func() {
		defer workers.Done()
		h.observeEvolution(ctx, postgresDSN)
	}()
	if h.mediaPoll != nil {
		workers.Add(1)
		go func() { defer workers.Done(); RunMedia(ctx, h.interval, h.pulse.BatchSize, h.mediaPoll, h.log) }()
	}
	if h.erasure != nil {
		workers.Add(1)
		go func() { defer workers.Done(); h.erasure.run(ctx, h.interval, h.pulse.BatchSize, h.log) }()
	}
	workers.Add(1)
	go func() { defer workers.Done(); h.dispatch.Run(ctx) }()
	defer workers.Wait()
	defer h.ready.Store(false)
	tick := time.NewTicker(h.interval)
	defer tick.Stop()
	for ctx.Err() == nil {
		stats, err := h.pulse.Tick(ctx)
		h.ticks.Add(1)
		h.fired.Add(uint64(stats.Fired))
		h.thawed.Add(uint64(stats.Thawed))
		h.weaves.Add(uint64(stats.Weaves))
		h.memoryConsolidations.Add(uint64(stats.MemoryConsolidations))
		h.joins.Add(uint64(stats.SwarmJoins))
		h.evolutionObservations.Add(uint64(stats.EvolutionObservations))
		h.evolutionCycles.Add(uint64(stats.EvolutionCycles))
		h.managedStreamsRetired.Add(uint64(stats.ManagedStreamsRetired))
		if stats.NotifyFailed {
			h.lostHints.Add(1)
		}
		h.ready.Store(err == nil)
		if err != nil && ctx.Err() == nil {
			h.failures.Add(1)
			h.log.Warn("scheduler tick failed", "error_type", "database_operation")
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// The durable pulse recovers receipts after disconnects. LISTEN also wakes the
// projection promptly so canary error detection need not wait for a timer tick.
func (h *Host) observeEvolution(ctx context.Context, dsn string) {
	direct := pgpool.DirectDSN(dsn, os.Getenv)
	listener, err := pgpool.Listen(ctx, direct, "lamp_evolution_observe")
	for err != nil {
		select {
		case <-ctx.Done():
			return
		case <-time.After(5 * time.Second):
		}
		listener, err = pgpool.Listen(ctx, direct, "lamp_evolution_observe")
	}
	defer listener.Close()
	for {
		for ctx.Err() == nil {
			result, err := h.pulse.applyOne(ctx, h.pulse.collectEvolution)
			if err != nil || result == noWork {
				break
			}
			h.evolutionObservations.Add(1)
		}
		select {
		case <-ctx.Done():
			return
		case _, ok := <-listener.Notify:
			if !ok {
				return
			}
		}
	}
}
func (h *Host) Handler(control http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/", telemetry.Middleware("scheduler.request", control))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if !h.ready.Load() {
			w.WriteHeader(503)
			return
		}
		w.WriteHeader(200)
	})
	stats := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]uint64{
			"ticks": h.ticks.Load(), "tick_errors": h.failures.Load(), "firings": h.fired.Load(),
			"timers_thawed": h.thawed.Load(), "memory_weaves": h.weaves.Load(),
			"memory_consolidations": h.memoryConsolidations.Load(), "swarm_joins": h.joins.Load(),
			"ready_hint_errors": h.lostHints.Load(), "evolution_observations": h.evolutionObservations.Load(),
			"evolution_cycles": h.evolutionCycles.Load(), "managed_streams_retired": h.managedStreamsRetired.Load(),
		})
	})
	scrape := telemetry.WithLocalMetrics(stats)
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Accept") == "application/json" {
			stats.ServeHTTP(w, r)
			return
		}
		scrape.ServeHTTP(w, r)
	})
	return mux
}
