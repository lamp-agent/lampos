package cluster

import (
	"cmp"
	"context"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/pkg/plugin"
)

// A control process receives active driver metadata over the same authenticated
// heartbeat as placement capacity. A user opening Studio never causes a fanout
// to every node, and node IDs and host configuration never reach the client.
type driverInventory struct {
	mu    sync.Mutex
	nodes map[string]driverReport
	ttl   time.Duration
}

type driverReport struct {
	expires time.Time
	plugins []plugin.Descriptor
}

func (d *driverInventory) observe(node string, list []plugin.Descriptor) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.nodes == nil {
		d.nodes = make(map[string]driverReport)
	}
	d.nodes[node] = driverReport{expires: time.Now().Add(d.ttl), plugins: list}
}

func (d *driverInventory) PluginDescriptors(ctx context.Context) []plugin.Descriptor {
	d.mu.Lock()
	defer d.mu.Unlock()
	type key struct{ id, version string }
	seen := map[key]plugin.Descriptor{}
	now := time.Now()
	for node, report := range d.nodes {
		if !now.Before(report.expires) {
			delete(d.nodes, node)
			continue
		}
		if ctx.Err() != nil {
			return nil
		}
		for _, p := range report.plugins {
			if p.Kind != plugin.SlotSandboxDriver || !strings.HasPrefix(p.ID, "sandbox.") || p.Health != "healthy" && p.Health != "unhealthy" {
				continue
			}
			k := key{p.ID, p.Version}
			if old, ok := seen[k]; !ok || old.Health == "healthy" && p.Health == "unhealthy" {
				seen[k] = p
			}
		}
	}
	out := make([]plugin.Descriptor, 0, len(seen))
	for _, p := range seen {
		p.ConfigSchema = plugin.PublicSchema(p.ConfigSchema)
		p.Dependencies = slices.Clone(p.Dependencies)
		out = append(out, p)
	}
	slices.SortFunc(out, func(a, b plugin.Descriptor) int {
		return cmp.Or(cmp.Compare(a.ID, b.ID), cmp.Compare(a.Version, b.Version))
	})
	return out
}

func activeDrivers(ctx context.Context, r *plugin.Registry, n *NodeConfig) []plugin.Descriptor {
	return slices.DeleteFunc(r.List(ctx), func(p plugin.Descriptor) bool {
		return p.Kind != plugin.SlotSandboxDriver || p.ID != "sandbox."+n.Driver && p.ID != "sandbox."+n.WorkerDriver
	})
}
