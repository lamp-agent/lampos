package cluster

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/pkg/plugin"
)

func TestDriverInventoryDeduplicatesAndExpires(t *testing.T) {
	inv := &driverInventory{ttl: time.Minute}
	healthy := plugin.Descriptor{ID: "sandbox.mock", Version: "1.0.0", Kind: plugin.SlotSandboxDriver, Health: "healthy", ConfigSchema: json.RawMessage(`{"type":"object","default":"private"}`)}
	other := healthy
	other.Kind = plugin.SlotProvider
	other.ID = "sandbox.other"
	bad := healthy
	bad.Health = "unhealthy"
	inv.observe("a", []plugin.Descriptor{healthy, other})
	inv.observe("b", []plugin.Descriptor{bad})
	list := inv.PluginDescriptors(t.Context())
	if len(list) != 1 || list[0].ID != healthy.ID || list[0].Health != "unhealthy" || string(list[0].ConfigSchema) != `{"type":"object"}` {
		t.Fatal(list)
	}
	inv.ttl = -time.Second
	inv.observe("b", []plugin.Descriptor{bad})
	if list = inv.PluginDescriptors(t.Context()); len(list) != 1 || list[0].Health != "healthy" {
		t.Fatal(list)
	}
}

func TestNodeListsSelectedDriversOnly(t *testing.T) {
	n := NodeConfig{Driver: "firecracker", WorkerDriver: "gvisor"}
	r, err := n.registry(t.Context(), nil, func(r *plugin.Registry) error {
		return r.Register(plugin.Base{Name: "sandbox.dormant", Slot: plugin.SlotSandboxDriver}, nil)
	})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(context.Background())
	got := activeDrivers(t.Context(), r, &n)
	if len(got) != 2 || got[0].ID != "sandbox.firecracker" || got[1].ID != "sandbox.gvisor" {
		t.Fatal(got)
	}
}
