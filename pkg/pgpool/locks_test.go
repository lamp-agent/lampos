package pgpool

import (
	"testing"
	"time"
)

func TestLockSettings(t *testing.T) {
	for _, tc := range []struct {
		budget, replicas, ceiling, timeout string
		want                               int
		wait                               time.Duration
	}{
		{"", "", "", "", 32, 0},
		{"720", "120", "", "10s", 6, 10 * time.Second},
		{"719", "120", "", "", 5, 0},
		{"720", "120", "2", "", 2, 0},
		{"", "", "1", "1ms", 1, time.Millisecond},
		{"100", "1", "", "1h", 32, time.Hour},
		{"100", "1", "64", "", 64, 0},
		{"1", "2", "", "", 0, 0},
		{"1", "", "", "", 0, 0},
		{"", "1", "", "", 0, 0},
		{"1", "0", "", "", 0, 0},
		{"", "", "0", "", 0, 0},
		{"65536", "1", "", "", 0, 0},
		{"", "", "-1", "", 0, 0},
		{"", "", "", "500us", 0, 0},
		{"", "", "", "61m", 0, 0},
		{"", "", "", "zero", 0, 0},
	} {
		env := map[string]string{
			"LAMP_PG_LOCK_POOL_BUDGET":       tc.budget,
			"LAMP_PG_LOCK_POOL_REPLICAS":     tc.replicas,
			"LAMP_PG_LOCK_POOL_MAX_CONNS":    tc.ceiling,
			"LAMP_PG_LOCK_POOL_WAIT_TIMEOUT": tc.timeout,
			"LAMP_PGPOOL_MAX_CONNS":          "21", // Never size the lock pool from the transaction pool.
		}
		cfg, err := LockSettings(func(k string) string { return env[k] })
		if (err != nil) != (tc.want == 0) || cfg.MaxConns != tc.want || cfg.WaitTimeout != tc.wait {
			t.Errorf("case %+v: got %+v, %v", tc, cfg, err)
		}
	}
}
