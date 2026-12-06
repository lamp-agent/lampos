// Package host wires resilience into the lifecycle of control-plane processes.
package host

import (
	"context"
	"errors"
	"os"
	"runtime/metrics"
	"strconv"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon/cluster"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

// Settings resolves deployment-wide thresholds. Split hosts share the URL and
// thresholds via their environment. A combined development lampd may run locally.
func Settings(cfg defcon.Config, getenv func(string) string) (defcon.Config, error) {
	if raw := getenv("LAMP_DEFCON_ESCALATE_AFTER"); raw != "" {
		count, err := strconv.Atoi(raw)
		if err != nil || count < 1 || count > 60 {
			return cfg, errors.New("invalid DEFCON escalation count")
		}
		cfg.EscalateAfter = count
	}
	for _, f := range []struct {
		key   string
		value *time.Duration
	}{
		{"LAMP_DEFCON_COOLDOWN", &cfg.Cooldown}, {"LAMP_DEFCON_INTERVAL", &cfg.Interval}, {"LAMP_DEFCON_SLOW_FIRST_TOKEN", &cfg.SlowFirstToken},
	} {
		if v := getenv(f.key); v != "" {
			var err error
			*f.value, err = time.ParseDuration(v)
			if err != nil {
				return cfg, errors.New("invalid DEFCON timing configuration")
			}
		}
	}
	return cfg.Normalized()
}

// CheckRegister is the read-only preflight for a configured shared controller.
func CheckRegister(ctx context.Context, cfg defcon.Config, getenv func(string) string) error {
	cfg, err := Settings(cfg, getenv)
	if err != nil {
		return err
	}
	store, err := cluster.Open(getenv("LAMP_DEFCON_VALKEY_URL"), cfg)
	if err != nil {
		return err
	}
	defer store.Close()
	return store.Check(ctx)
}

func Start(ctx context.Context, name string, telemetryCfg telemetry.Config, cfg defcon.Config) (func(), error) {
	cfg, err := Settings(cfg, os.Getenv)
	if err != nil {
		return nil, err
	}
	url := os.Getenv("LAMP_DEFCON_VALKEY_URL")
	if cfg.Enabled && url == "" && name != "lampd" {
		return nil, errors.New("split DEFCON hosts require LAMP_DEFCON_VALKEY_URL")
	}
	stopTelemetry, err := telemetry.StartService(ctx, name, telemetryCfg)
	if err != nil {
		return nil, err
	}
	if !cfg.Enabled && url == "" {
		return stopTelemetry, nil
	}
	stopControl, err := startControl(ctx, cfg, url)
	if err != nil {
		stopTelemetry()
		return nil, err
	}
	return func() { stopControl(); stopTelemetry() }, nil
}
func startControl(parent context.Context, cfg defcon.Config, url string) (func(), error) {
	ctx, cancel := context.WithCancel(parent)
	c, err := defcon.New(cfg, telemetry.AuditDefconTransition)
	if err != nil {
		cancel()
		return nil, err
	}
	var store *cluster.Store
	if url != "" {
		store, err = cluster.Open(url, cfg)
		if err == nil {
			init, stop := context.WithTimeout(ctx, 3*time.Second)
			_, _, err = store.Apply(init, defcon.Vote, defcon.Normal)
			if err == nil {
				err = c.Connect(init, store)
			}
			stop()
		}
		if err != nil {
			cancel()
			if store != nil {
				store.Close()
			}
			return nil, err
		}
	}
	uninstall, err := defcon.Install(c)
	if err != nil {
		cancel()
		if store != nil {
			store.Close()
		}
		return nil, err
	}
	var wg sync.WaitGroup
	if store != nil {
		wg.Add(1)
		go func() { defer wg.Done(); store.Watch(ctx, func() { _ = c.Refresh(ctx) }) }()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(cfg.Interval)
		defer ticker.Stop()
		samples := []metrics.Sample{{Name: "/memory/classes/total:bytes"}, {Name: "/memory/classes/heap/released:bytes"}, {Name: "/gc/gomemlimit:bytes"}}
		for {
			select {
			case <-ctx.Done():
				return
			case t := <-ticker.C:
				s := c.SampleWindow()
				metrics.Read(samples)
				used, limit := samples[0].Value.Uint64()-samples[1].Value.Uint64(), samples[2].Value.Uint64()
				if limit > 0 && used >= limit-limit/4 {
					s.Pressure = true
				}
				_ = c.Observe(ctx, t, s)
			}
		}
	}()
	return sync.OnceFunc(func() {
		cancel()
		wg.Wait()
		uninstall()
		if store != nil {
			store.Close()
		}
	}), nil
}
