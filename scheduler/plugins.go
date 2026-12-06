package scheduler

import (
	"context"
	"errors"

	"database/sql"
	"encoding/json"

	"strings"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/pulse"
	"github.com/lamp-agent/lampos/pkg/plugin"
	"github.com/lamp-agent/lampos/pkg/plugin/extension"
	"github.com/lamp-agent/lampos/pkg/plugin/extension/store"
	"github.com/lamp-agent/lampos/scheduler/adapters"
)

// PluginRegistration adds compiled adapters to an isolated scheduler host.
type PluginRegistration func(*plugin.Registry) error

func newAdapters(ctx context.Context, register PluginRegistration) (*plugin.Registry, error) {
	r := plugin.NewRegistry()
	if err := adapters.RegisterBuiltins(r); err != nil {
		return nil, err
	}
	if register != nil {
		if err := register(r); err != nil {
			return nil, err
		}
	}
	if err := adapters.Check(r); err != nil {
		return nil, err
	}
	if err := r.Start(ctx); err != nil {
		return nil, err
	}
	return r, nil
}

// A bare Store is also used by the offline evaluator. Its resource-free
// built-ins have process lifetime. A serving Host owns a separate registry.
var defaults = sync.OnceValues(func() (*plugin.Registry, error) {
	return newAdapters(context.Background(), nil)
})

func (s *Store) registry() (*plugin.Registry, error) {
	if s.Adapters != nil {
		return s.Adapters, nil
	}
	return defaults()
}

// The transaction has already verified the trigger binding, HMAC and actor.
// Read exactly one scope under a lock so a removal cannot race a new receipt.
func (s *Store) projectEvent(ctx context.Context, tx *sql.Tx, c pulse.Caller, agent string, ev pulse.Event) (json.RawMessage, error) {
	r, err := s.registry()
	if err != nil {
		return nil, err
	}
	source, runtime := strings.CutPrefix(ev.Adapter, adapters.ExtensionPrefix)
	if !runtime {
		return adapters.Event(ctx, r, ev.Adapter, ev.Payload)
	}
	if source == "" {
		return nil, api.ErrInvalid
	}
	scope := extension.Scope{TenantID: c.Owner.TenantID}
	if app, ok := strings.CutPrefix(c.Owner.TenantID, "app."); ok {
		scope.AppID = app
	} else {
		scope.AgentID = agent
	}
	packages, err := store.ListTx(ctx, tx, scope)
	if err != nil {
		return nil, err
	}
	return adapters.Transform(ctx, r, packages, source, ev.Payload)
}

func (h *Host) PluginDescriptors(ctx context.Context) []plugin.Descriptor {
	if h.Control == nil || h.Control.Adapters == nil {
		return nil
	}
	return h.Control.Adapters.List(ctx)
}

// Close runs after draining HTTP requests and periodic workers.
func (h *Host) Close() error {
	workerErr := h.erasure.close()
	if h.Control == nil || h.Control.Adapters == nil {
		return workerErr
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return errors.Join(workerErr, h.Control.Adapters.Close(ctx))
}

func (h *Host) publishAdapters(ctx context.Context) {
	store.Report(ctx, h.Control.DB, "lamp-scheduler", h.PluginDescriptors, h.log)
}
