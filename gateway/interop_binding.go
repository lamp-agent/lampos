package gateway

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io/fs"
	"sort"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/gateway/interop"
)

type interopTaskKey struct{ scope, id string }
type interopBinding struct {
	hash         [sha256.Size]byte
	session, run string
}

type interopTaskMemory struct {
	mu       sync.Mutex
	tasks    map[interopTaskKey]interopBinding
	runs     map[string]interopTaskKey
	sessions map[string]map[string]uint64
	serial   uint64
}

func interopDigest(parts ...string) [sha256.Size]byte {
	raw, _ := json.Marshal(parts)
	return sha256.Sum256(raw)
}

func interopOperation(parts ...string) string {
	h := interopDigest(parts...)
	return hex.EncodeToString(h[:])
}

// bindInterop reserves the task's original intent before admission. A retry
// after a lost commit response uses the same native operation ID, including
// after a replica change. No database lock is held across runtime admission.
func (s *service) bindInterop(ctx context.Context, c interop.Caller, q interop.Request, run func(interop.Request, string) (interop.Reply, error)) (interop.Reply, error) {
	var empty interop.Reply
	if err := ctx.Err(); err != nil {
		return empty, err
	}
	if c.Owner.Validate() != nil || !api.ValidAgentID(c.AgentID) || (c.Protocol != "mcp" && c.Protocol != "a2a") || (q.SessionID != "" && !validCallID(q.SessionID)) {
		return empty, api.ErrInvalid
	}
	scope := c.Key()
	var intent *[sha256.Size]byte
	switch q.Action {
	case interop.Submit:
		if !utf8.ValidString(q.Text) || len(q.Text) > 256<<10 || strings.TrimSpace(q.Text) == "" || strings.ContainsRune(q.Text, 0) {
			return empty, api.ErrInvalid
		}
		if c.Protocol == "mcp" && q.TaskID == "" {
			if q.OperationID == "" {
				q.OperationID = newUUID()
			}
			q.TaskID = "mcp-" + interopOperation("mcp-task", scope, q.OperationID)
		}
		h := interopDigest(scope, q.SessionID, q.Text)
		intent = &h
	case interop.PushGet, interop.PushSet:
		if c.Protocol != "a2a" {
			return empty, api.ErrForbidden
		}
	case interop.Get, interop.Cancel, interop.Respond, interop.Events:
	default:
		return empty, api.ErrInvalid
	}
	if !api.ValidExternalID(q.TaskID) {
		return empty, api.ErrInvalid
	}
	key := interopTaskKey{scope, q.TaskID}
	b, err := s.interopBindingFor(ctx, c, key, intent)
	if err != nil {
		return empty, err
	}
	if intent != nil && b.hash != *intent {
		return empty, api.ErrConflict
	}
	if b.run == "" {
		if intent == nil {
			return empty, fs.ErrNotExist
		}
		q.OperationID = interopOperation("interop-run", scope, key.id)
	} else {
		if q.SessionID != "" && q.SessionID != b.session {
			return empty, fs.ErrNotExist
		}
		q.SessionID = b.session
		if q.Action == interop.Submit {
			q.Action = interop.Get
		}
	}
	out, err := run(q, b.run)
	if err != nil {
		return empty, err
	}
	t := &out.Task
	if b.run == "" {
		if !validCallID(t.RunID) || !validCallID(t.SessionID) || q.SessionID != "" && q.SessionID != t.SessionID {
			return empty, api.ErrConflict
		}
		b.run, b.session = t.RunID, t.SessionID
		if err := s.finishInteropBinding(ctx, key, b); err != nil {
			return empty, err
		}
	} else if t.RunID != "" && t.RunID != b.run || t.SessionID != "" && t.SessionID != b.session {
		return empty, api.ErrConflict
	}
	t.ID, t.RunID, t.SessionID = key.id, b.run, b.session
	return out, nil
}

// A pending reservation is invisible to task and resource reads. Only
// identical submissions can finish it, even if a different worker retries.
func (s *service) interopBindingFor(ctx context.Context, c interop.Caller, k interopTaskKey, intent *[sha256.Size]byte) (interopBinding, error) {
	if s.db == nil {
		m := &s.interopTasks
		m.mu.Lock()
		defer m.mu.Unlock()
		if b, ok := m.tasks[k]; ok {
			return b, nil
		}
		if intent == nil {
			return interopBinding{}, fs.ErrNotExist
		}
		if m.tasks == nil {
			m.tasks = make(map[interopTaskKey]interopBinding)
			m.runs = make(map[string]interopTaskKey)
			m.sessions = make(map[string]map[string]uint64)
		}
		b := interopBinding{hash: *intent}
		m.tasks[k] = b
		return b, nil
	}
	if intent != nil {
		res, err := s.db.ExecContext(ctx, `INSERT INTO interop_tasks
    (scope_key,task_id,request_hash,tenant_id,user_id,app_id,actor_id,actor_type,agent_id,protocol)
    VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) ON CONFLICT (scope_key,task_id) DO NOTHING`,
			k.scope, k.id, intent[:], c.Owner.TenantID, c.Owner.UserID, c.AppID, c.ActorID, c.ActorType, c.AgentID, c.Protocol)
		if err != nil {
			return interopBinding{}, err
		}
		if n, err := res.RowsAffected(); err != nil {
			return interopBinding{}, err
		} else if n == 1 {
			return interopBinding{hash: *intent}, nil
		}
	}
	return s.readInteropBinding(ctx, k)
}

func (s *service) readInteropBinding(ctx context.Context, k interopTaskKey) (interopBinding, error) {
	var b interopBinding
	var raw []byte
	err := s.db.QueryRowContext(ctx, `SELECT request_hash,coalesce(session_id::text,''),coalesce(run_id::text,'')
   FROM interop_tasks WHERE scope_key=$1 AND task_id=$2`, k.scope, k.id).Scan(&raw, &b.session, &b.run)
	if errors.Is(err, sql.ErrNoRows) {
		return b, fs.ErrNotExist
	}
	if err != nil {
		return b, err
	}
	if len(raw) != len(b.hash) {
		return b, api.ErrConflict
	}
	copy(b.hash[:], raw)
	return b, nil
}

func (s *service) finishInteropBinding(ctx context.Context, k interopTaskKey, b interopBinding) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.db == nil {
		m := &s.interopTasks
		m.mu.Lock()
		defer m.mu.Unlock()
		old, ok := m.tasks[k]
		if !ok || old.hash != b.hash {
			return api.ErrConflict
		}
		if old == b {
			return nil
		}
		if _, used := m.runs[b.run]; used || old.run != "" {
			return api.ErrConflict
		}
		m.tasks[k], m.runs[b.run] = b, k
		if m.sessions[k.scope] == nil {
			m.sessions[k.scope] = make(map[string]uint64)
		}
		m.serial++
		m.sessions[k.scope][b.session] = m.serial
		return nil
	}
	res, err := s.db.ExecContext(ctx, `UPDATE interop_tasks SET session_id=$4,run_id=$5
   WHERE scope_key=$1 AND task_id=$2 AND request_hash=$3 AND run_id IS NULL`, k.scope, k.id, b.hash[:], b.session, b.run)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil || n == 1 {
		return err
	}
	// Another request may have attached the exact same receipt meanwhile.
	old, err := s.readInteropBinding(ctx, k)
	if err != nil {
		return err
	}
	if old != b {
		return api.ErrConflict
	}
	return nil
}

// MCP resources are discoverable only through sessions previously bound to
// this caller. The resource service separately rechecks current grants.
func (s *service) interopSessions(ctx context.Context, c interop.Caller, limit int) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.Protocol != "mcp" || c.Owner.Validate() != nil || !api.ValidAgentID(c.AgentID) {
		return nil, api.ErrForbidden
	}
	if limit <= 0 {
		return nil, api.ErrInvalid
	}
	scope := c.Key()
	var ids []string
	if s.db == nil {
		m := &s.interopTasks
		m.mu.Lock()
		defer m.mu.Unlock()
		sessions := m.sessions[scope]
		for id := range sessions {
			ids = append(ids, id)
		}
		sort.Slice(ids, func(i, j int) bool { return sessions[ids[i]] > sessions[ids[j]] })
		return ids[:min(limit, len(ids))], nil
	}
	rows, err := s.db.QueryContext(ctx, `SELECT session_id::text FROM interop_tasks
    WHERE scope_key=$1 AND run_id IS NOT NULL GROUP BY session_id
    ORDER BY max(created_at) DESC,session_id LIMIT $2`, scope, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func (s *service) interopSession(ctx context.Context, c interop.Caller, sid string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.Protocol != "mcp" || c.Owner.Validate() != nil || !api.ValidAgentID(c.AgentID) || !validCallID(sid) {
		return fs.ErrNotExist
	}
	scope := c.Key()
	if s.db == nil {
		m := &s.interopTasks
		m.mu.Lock()
		defer m.mu.Unlock()
		if _, ok := m.sessions[scope][sid]; !ok {
			return fs.ErrNotExist
		}
		return nil
	}
	var found int
	err := s.db.QueryRowContext(ctx, `SELECT 1 FROM interop_tasks
   WHERE scope_key=$1 AND session_id=$2 AND run_id IS NOT NULL LIMIT 1`, scope, sid).Scan(&found)
	if errors.Is(err, sql.ErrNoRows) {
		return fs.ErrNotExist
	}
	return err
}
