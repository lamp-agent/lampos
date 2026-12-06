package snapshot

import (
	"context"
	"errors"
	"strings"

	"github.com/lamp-agent/lampos/api"
)

// Purge includes superseded and unreferenced archives of this exact disk.
// The object backend must remove previous versions as well as visible keys.
func (a *Archive) Purge(ctx context.Context, owner api.Scope, id string) error {
	prefix, err := objectPrefix(owner, id)
	if err != nil {
		return err
	}
	store, ok := a.objects.(interface {
		DeletePrefix(context.Context, string) error
	})
	if !ok {
		return errors.New("snapshot backend does not support deletion")
	}
	return store.DeletePrefix(ctx, prefix)
}

func (m *Memory) DeletePrefix(ctx context.Context, prefix string) error {
	if prefix == "" || !strings.HasSuffix(prefix, "/") {
		return api.ErrInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for key := range m.data {
		if err := ctx.Err(); err != nil {
			return err
		}
		if strings.HasPrefix(key, prefix) {
			delete(m.data, key)
		}
	}
	return ctx.Err()
}
