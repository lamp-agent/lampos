// Package evolved composes the offline worker at the two authorized service entry points.
package evolved

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"regexp"
	"sync"
	"time"

	wire "github.com/lamp-agent/lampos/api/evolution"
	"github.com/lamp-agent/lampos/api/s3"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/evolution/arena"
	"github.com/lamp-agent/lampos/evolution/crystallizer"
	"github.com/lamp-agent/lampos/evolution/miner"
	"github.com/lamp-agent/lampos/evolution/mutator"
	"github.com/lamp-agent/lampos/evolution/pipeline"
	"github.com/lamp-agent/lampos/evolution/storage"
	"github.com/lamp-agent/lampos/evolution/workflow"
	"github.com/lamp-agent/lampos/gateway"
	"github.com/lamp-agent/lampos/harness/registry"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/lifecycle"
	"github.com/lamp-agent/lampos/pkg/pgpool"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	resiliencehost "github.com/lamp-agent/lampos/pkg/resilience/host"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lib/pq"
)

type bundleStore interface {
	mutator.BundlePublisher
	OpenBundle(context.Context, string) (io.ReadCloser, error)
}

type s3Bundles struct{ *s3.Client }

func (s s3Bundles) OpenBundle(ctx context.Context, digest string) (io.ReadCloser, error) {
	key, err := skillbundle.ObjectKey(digest)
	if err != nil {
		return nil, err
	}
	return s.OpenBoundedStream(ctx, key, skillbundle.MaxCompressed)
}

// The arena publishes its built-in packages via Put. Both publishing paths
// use the same immutable write contract.
type pinnedBundles struct{ bundleStore }

func (b pinnedBundles) Put(ctx context.Context, key, mime string, data []byte) error {
	return b.PutImmutable(ctx, key, mime, data)
}

func openBundles(cfg gateway.ObjectConfig) (pinnedBundles, mutator.BundlePublisher, error) {
	var cas bundleStore
	var err error
	switch {
	case cfg.Bucket != "":
		client, openErr := s3.New(s3.Config{Endpoint: cfg.Endpoint, Region: cfg.Region, Bucket: cfg.Bucket, AccessKey: os.Getenv(cfg.AccessKeyEnv), SecretKey: os.Getenv(cfg.SecretKeyEnv), SessionToken: os.Getenv(cfg.SessionTokenEnv)})
		if openErr != nil {
			return pinnedBundles{}, nil, openErr
		}
		cas = s3Bundles{client}
	case os.Getenv("LAMP_SKILL_BUNDLE_DIR") != "":
		cas, err = skillbundle.NewDirectory(os.Getenv("LAMP_SKILL_BUNDLE_DIR"))
	default:
		// Prompt-only campaigns can evaluate built-ins without a shared CAS.
		// Publishing a new skill requires a store also accessible to runtime.
		return pinnedBundles{skillbundle.NewMemory()}, nil, nil
	}
	return pinnedBundles{cas}, cas, err
}

type deployment struct {
	path, dsn  string
	cfg        gateway.Config
	redactions []*regexp.Regexp
}

// Prepare validates the offline worker before its control listener or pools open.
func Prepare(path string) (*deployment, error) {
	dsn := os.Getenv("LAMP_EVOLUTION_POSTGRES_DSN")
	if dsn == "" {
		dsn = os.Getenv("LAMP_POSTGRES_DSN")
	}
	if dsn == "" {
		return nil, errors.New("configure a PostgreSQL primary for lamp-evolved")
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	cfg, err := gateway.Load(file, os.Getenv)
	file.Close()
	if err != nil {
		return nil, err
	}
	if err := pgpool.Validate(dsn, 12, os.Getenv); err != nil {
		return nil, err
	}
	architects := cfg.Providers.Routes[providers.EvolutionArchitect]
	if len(architects) == 0 {
		return nil, errors.New("configure provider route evolution.architect")
	}
	if err := cfg.Providers.ValidateCredentials(architects, os.Getenv); err != nil {
		return nil, err
	}
	redactions := make([]*regexp.Regexp, 0, len(cfg.Eval.RedactPatterns))
	for i, pattern := range cfg.Eval.RedactPatterns {
		re, compileErr := regexp.Compile(pattern)
		if compileErr != nil || re.MatchString("") {
			return nil, fmt.Errorf("eval.redact_patterns[%d] must match nonempty text", i)
		}
		redactions = append(redactions, re)
	}
	return &deployment{path: path, dsn: dsn, cfg: cfg, redactions: redactions}, nil
}

// Open starts the standalone worker after its control listener has been acquired.
func (d *deployment) Open(parent context.Context, logger *slog.Logger) (wire.Control, func() error, error) {
	return d.start(parent, logger, true)
}

func (d *deployment) start(parent context.Context, logger *slog.Logger, standalone bool) (wire.Control, func() error, error) {
	path, dsn, cfg, redactions := d.path, d.dsn, d.cfg, d.redactions
	var err error
	// Embedded workers share lampd's process-wide SDK and admin listener.
	var stopTelemetry func()
	var started bool
	if standalone {
		stopTelemetry, err = resiliencehost.Start(parent, "lamp-evolved", cfg.Telemetry, cfg.Resilience.Defcon)
		if err != nil {
			return nil, nil, err
		}
		defer func() {
			if !started {
				stopTelemetry()
			}
		}()
	}
	bundles, publisher, err := openBundles(cfg.Objects)
	if err != nil {
		return nil, nil, err
	}
	backend := os.Getenv("LAMP_EVOLUTION_ARENA_BACKEND")
	if backend == "" {
		backend = "hermetic"
	}
	open := gateway.OpenEvalEnvironment
	if !standalone {
		open = gateway.OpenEmbeddedEvalEnvironment
	}
	env, err := open(parent, path, backend)
	if err != nil {
		return nil, nil, err
	}
	cleanupEnv := true
	defer func() {
		if cleanupEnv {
			env.Close()
		}
	}()
	if env.Chat == nil || env.ModelForRole == nil || env.ModelForRole(providers.EvolutionArchitect) == "" {
		return nil, nil, errors.New("configure provider route evolution.architect")
	}
	db, err := pgpool.Open(parent, dsn, 12, os.Getenv)
	if err != nil {
		return nil, nil, errors.New("invalid evolution database configuration")
	}
	keepDB := false
	defer func() {
		if !keepDB {
			db.Close()
		}
	}()
	check, stop := context.WithTimeout(parent, 8*time.Second)
	if err = lifecycle.CheckSchema(check, db, "postgres"); err != nil {
		stop()
		return nil, nil, err
	}
	var ready bool
	err = db.QueryRowContext(check, `SELECT NOT EXISTS (SELECT c.suite_version,c.business_feedback_count,es.digest,es.cases,es.canary_eligible,f.broken_skill_digest, f.failed_step, f.recovery_run_id,
		a.action, a.workflow_operation_id, r.receipt, w.workflow, j.browser_trace_incomplete,v.delegation_contract,v.specialist_badge
		FROM evolution_campaigns c,evolution_agent_suites es, friction_signals f, browser_action_traces a, browser_workflow_receipts r, evolution_browser_workflows w, agent_runs j,agent_versions v,platform_agent_releases pr,evolution_canary_enrollments ce LIMIT 0)`).Scan(&ready)
	if err != nil || !ready {
		stop()
		return nil, nil, errors.New("evolution database unavailable or missing migration 0037")
	}
	err = env.VerifyArenaIsolation(check, db)
	stop()
	if err != nil {
		return nil, nil, fmt.Errorf("verify evaluation database isolation: %w", err)
	}
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return nil, nil, err
	}
	special := &specialistSuite{}
	var toolReplay wire.ToolReplayPolicy
	if mode := env.ToolContinuationMode(); mode != "" {
		toolReplay, err = wire.ToolReplayForMode(mode)
		if err != nil {
			return nil, nil, fmt.Errorf("invalid arena tool continuation mode: %w", err)
		}
	} else {
		logger.WarnContext(parent, "tool fixture evolution requires durable.tool_continuation_mode in the shared Runtime and Arena configuration")
	}
	repository := storage.NewSpecialistPostgres(db, special).WithToolReplayPolicy(toolReplay)
	special.bind = env.ArenaDrivers(registry.NewPostgres(db), bundles, repository.GetPolicy)
	anchor := arena.NewWithRubricJudge(special.bind, env.Judge)
	special.anchors = anchor.EvaluateAnchors
	harvest := gateway.NewEvolutionHarvester(store.NewPostgres(db), redactions...)
	architect := mutator.Service{Resolve: env.Chat, Bundles: publisher}
	if publisher != nil {
		architect.VerifySkill = configuredSkillVerifier(parent)
	}
	worker := pipeline.Worker{
		ToolReplayPolicy: toolReplay,
		Paused:           func() bool { return defcon.Current() >= defcon.ShedLuxury },
		Store:            repository, ID: hex.EncodeToString(id[:]),
		Miner:   miner.Miner{Harvest: harvest},
		Mutator: architect,
		Arena:   anchor, Specialists: special,
	}
	if architect.VerifySkill != nil {
		worker.VerifyTransform = transformVerifier(bundles)
	}
	// Keep the read-only evaluation CAS separate from the shared publisher.
	// A browser campaign without a shared destination must fail closed.
	browser := workflow.Stage{Source: repository, Harvest: harvest, Compiler: crystallizer.BrowserTraceCrystallizer{Resolve: env.Chat}}
	if publisher != nil {
		browser.Bundles = bundles
	}
	worker.Browser = browser
	ctx, cancel := context.WithCancel(parent)
	listener := pq.NewListener(pgpool.DirectDSN(dsn, os.Getenv), 100*time.Millisecond, 5*time.Second, nil)
	if err := listener.Listen("lamp_evolution_watch"); err != nil {
		cancel()
		listener.Close()
		return nil, nil, errors.New("could not subscribe to evolution notifications")
	}
	keepDB, cleanupEnv = true, false
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for ctx.Err() == nil {
			claimed, err := worker.RunOnce(ctx)
			if err != nil && ctx.Err() == nil {
				logger.Warn("evolution campaign attempt failed")
			}
			if claimed && err == nil {
				continue
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
		}
	}()
	go func() {
		defer wg.Done()
		tick := time.NewTicker(500 * time.Millisecond)
		defer tick.Stop()
		for ctx.Err() == nil {
			updated, err := repository.Watch(ctx)
			if err != nil && ctx.Err() == nil {
				logger.Warn("evolution watchdog query failed")
			} else if updated > 0 {
				logger.Info("updated evolution rollouts", "count", updated)
			}
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			case <-listener.Notify:
			}
		}
	}()
	closeFn := sync.OnceValue(func() error {
		if stopTelemetry != nil {
			defer stopTelemetry()
		}
		cancel()
		err := listener.Close()
		wg.Wait()
		return errors.Join(err, env.Close(), db.Close())
	})
	started = true
	return repository, closeFn, nil
}

func Dev(ctx context.Context, path string, logger *slog.Logger) (wire.Control, func() error, error) {
	d, err := Prepare(path)
	if err != nil {
		return nil, nil, fmt.Errorf("initialize development evolution worker: %w", err)
	}
	control, closeFn, err := d.start(ctx, logger, false)
	if err != nil {
		return nil, nil, fmt.Errorf("initialize development evolution worker: %w", err)
	}
	return control, closeFn, nil
}
