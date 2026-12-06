package store

import (
	"cmp"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/lamp-agent/lampos/pkg/plugin"
)

// Publish replaces one process's snapshot. The database clock is authoritative
// for both deletion and lookup, so process clock skew cannot prolong a lease.
// Only public schemas and health metadata are persisted, never plugin config.
func Publish(ctx context.Context, db *sql.DB, role, instance string, list []plugin.Descriptor) error {
	if len(role) == 0 || len(role) > 64 || len(instance) == 0 || len(instance) > 256 {
		return plugin.ErrInvalid
	}
	public := make([]plugin.Descriptor, 0, len(list))
	for _, d := range list {
		d.ConfigSchema = plugin.PublicSchema(d.ConfigSchema)
		if d.ConfigSchema == nil || severity(d.Health) < 0 {
			return plugin.ErrInvalid
		}
		public = append(public, d)
	}
	raw, err := json.Marshal(public)
	if err != nil {
		return fmt.Errorf("encode plugin health: %w", err)
	}
	_, err = db.ExecContext(ctx, `INSERT INTO plugin_process_health(service_role,instance_id,descriptors,expires_at)
      VALUES($1,$2,$3,statement_timestamp()+interval '90 seconds')
      ON CONFLICT(service_role,instance_id) DO UPDATE
        SET descriptors=excluded.descriptors,expires_at=excluded.expires_at
        WHERE plugin_process_health.expires_at <= excluded.expires_at`, role, instance, string(raw))
	if err != nil {
		return fmt.Errorf("publish plugin health: %w", err)
	}
	// Sweep in a separate statement. Two recovering replicas must never lock
	// each other's expired rows before refreshing their own snapshots.
	_, err = db.ExecContext(ctx, `DELETE FROM plugin_process_health WHERE (service_role,instance_id) IN (
	    SELECT service_role,instance_id FROM plugin_process_health
	    WHERE expires_at <= statement_timestamp()
	    ORDER BY expires_at LIMIT 128 FOR UPDATE SKIP LOCKED)`)
	if err != nil {
		return fmt.Errorf("expire plugin health: %w", err)
	}
	return nil
}

// Live never includes expired processes, even if no writer remains to clean
// up stale rows. Collapse identical replica snapshots before sending them to
// the gateway, with stable ordering for same-version metadata.
func Live(ctx context.Context, db *sql.DB) ([]plugin.Descriptor, error) {
	rows, err := db.QueryContext(ctx, `SELECT DISTINCT descriptors FROM plugin_process_health
        WHERE expires_at>statement_timestamp() ORDER BY descriptors`)
	if err != nil {
		return nil, fmt.Errorf("list plugin health: %w", err)
	}
	defer rows.Close()
	var snapshots [][]plugin.Descriptor
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, fmt.Errorf("scan plugin health: %w", err)
		}
		var list []plugin.Descriptor
		if err := json.Unmarshal(raw, &list); err != nil {
			return nil, fmt.Errorf("decode plugin health: %w", err)
		}
		snapshots = append(snapshots, list)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read plugin health: %w", err)
	}
	return Merge(snapshots...), nil
}

func severity(status string) int {
	switch status {
	case "healthy":
		return 0
	case "registered", "starting", "started":
		return 1
	case "draining", "closed":
		return 2
	case "unhealthy":
		return 3
	}
	return -1
}

// Merge retains different versions during rolling upgrades and reports a
// failing replica even when other instances of that plugin are healthy.
func Merge(lists ...[]plugin.Descriptor) []plugin.Descriptor {
	type key struct {
		kind        plugin.Kind
		id, version string
	}
	seen := make(map[key]int)
	result := []plugin.Descriptor{}
	for _, list := range lists {
		for _, d := range list {
			k := key{d.Kind, d.ID, d.Version}
			if i, ok := seen[k]; ok {
				if severity(d.Health) > severity(result[i].Health) {
					result[i].Health = d.Health
				}
				continue
			}
			seen[k] = len(result)
			result = append(result, d)
		}
	}
	slices.SortFunc(result, func(a, b plugin.Descriptor) int {
		return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.ID, b.ID), cmp.Compare(a.Version, b.Version))
	})
	return result
}

// Report keeps one process visible while it serves requests. Shutdown removes
// only this instance. The database TTL still covers abrupt process loss.
func Report(ctx context.Context, db *sql.DB, role string, list func(context.Context) []plugin.Descriptor, log *slog.Logger) {
	instance := rand.Text()
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, _ = db.ExecContext(cleanup, "DELETE FROM plugin_process_health WHERE service_role=$1 AND instance_id=$2", role, instance)
	}()
	tick := time.NewTicker(30 * time.Second)
	defer tick.Stop()
	for ctx.Err() == nil {
		probe, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := Publish(probe, db, role, instance, list(probe))
		cancel()
		if err != nil && ctx.Err() == nil && log != nil {
			log.Warn("plugin inventory unavailable", "role", role)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}
