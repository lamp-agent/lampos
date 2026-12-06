package store

import (
	"context"
	"fmt"
	"sort"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
)

func validateTaskPage(owner api.Scope, afterID string, limit int) error {
	if err := owner.Validate(); err != nil {
		return err
	}
	if afterID != "" && !validID(afterID) {
		return fmt.Errorf("%w: malformed session cursor", api.ErrInvalid)
	}
	return validPage(limit)
}

func (m *Memory) ListTasks(ctx context.Context, owner api.Scope, afterID string, limit int) ([]harness.Session, error) {
	if err := validateTaskPage(owner, afterID, limit); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	m.mu.RLock()
	out := make([]harness.Session, 0)
	for id, h := range m.sessions {
		s := h.session
		if s.Owner == owner && s.Kind == harness.Task && !h.archived && id > afterID {
			out = append(out, s)
		}
	}
	m.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	if len(out) > limit {
		out = out[:limit]
	}
	rows := make([]*harness.Session, len(out))
	for i := range out {
		rows[i] = &out[i]
	}
	if err := m.loadSessionRevisions(ctx, owner, rows); err != nil {
		return nil, err
	}
	return out, nil
}

func (m *Memory) RenameTask(ctx context.Context, owner api.Scope, id, title string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateTitle(title, false); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	h, err := m.find(owner, id)
	if err != nil {
		return err
	}
	if h.session.Kind != harness.Task {
		return api.ErrForbidden
	}
	h.session.Title = title
	return nil
}
