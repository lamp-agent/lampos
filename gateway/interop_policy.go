package gateway

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/interop"
	"github.com/lamp-agent/lampos/harness/registry"
)

// The memory fixture uses the same registry scope as a normal Agent call.
// Agent IDs are unique across all owners in a deployment.
type interopPolicyStore struct {
	mu      sync.Mutex
	configs map[string]interop.Config
	limits  map[interopBucket]interopWindow
}

type interopBucket struct{ agent, app string }
type interopWindow struct {
	minute int64
	used   int
}

func checkInteropSchema(ctx context.Context, db *sql.DB) error {
	if _, err := db.ExecContext(ctx, `SELECT d.interop_config, a.interop_config, r.agent_id, r.app_id, r.window_start, r.used,
		t.scope_key, t.task_id, t.request_hash, t.session_id, t.run_id, t.protocol,
		p.scope_key, p.task_id, p.run_id, p.push_id, p.signing_key, p.endpoint, o.a2a_push_id
		FROM agent_definitions d,tenant_apps a,interop_rate_limits r,interop_tasks t,a2a_push_configs p,outbox_events o LIMIT 0`); err != nil {
		return err
	}
	var ready bool
	if err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM pg_catalog.pg_trigger
		WHERE tgrelid='agent_runs'::regclass AND tgname='run_a2a_push'
		AND tgfoid='lamp_capture_a2a_push()'::regprocedure AND tgenabled IN ('O','A') AND NOT tgisinternal)`).Scan(&ready); err != nil {
		return err
	}
	if !ready {
		return errors.New("A2A outbox trigger is inactive")
	}
	return nil
}

func decodeInteropPolicy(raw []byte) (interop.Config, error) {
	var c interop.Config
	if err := json.Unmarshal(raw, &c); err != nil {
		return interop.Config{}, api.ErrForbidden
	}
	c, err := c.Normalize()
	if err != nil {
		return interop.Config{}, api.ErrForbidden
	}
	return c, nil
}

// interopConfig is a full replacement. Neither an installation nor a
// same-named user in another tenant grants the creator's management rights.
func (s *service) interopConfig(ctx context.Context, owner api.Scope, agentID string, put *interop.Config) (interop.Config, error) {
	var zero, policy interop.Config
	if owner.Validate() != nil || !api.ValidAgentID(agentID) {
		return zero, api.ErrInvalid
	}
	if err := s.authorizeAppAgent(ctx, owner, agentID); err != nil {
		return zero, err
	}
	if put != nil {
		var err error
		policy, err = put.Normalize()
		if err != nil {
			return zero, api.ErrInvalid
		}
	}
	if s.db == nil {
		if s.agents == nil {
			return zero, errWorkbenchUnavailable
		}
		snap, err := s.agents.Get(ctx, owner, agentID, 0)
		if err != nil {
			return zero, interopAccessError(err)
		}
		if snap.Definition.Visibility == registry.System || snap.Definition.OwnerUserID != owner.UserID {
			return zero, api.ErrForbidden
		}
		m := &s.interopPolicy
		m.mu.Lock()
		defer m.mu.Unlock()
		if put != nil {
			if m.configs == nil {
				m.configs = make(map[string]interop.Config)
			}
			m.configs[agentID] = policy
		}
		return m.configs[agentID].Normalize()
	}
	const creator = ` WHERE d.id=$1 AND d.status='ACTIVE' AND d.visibility IN ('PRIVATE','PUBLIC')
		AND d.owner_user_id=u.id AND u.tenant_id=sha256(convert_to($2,'UTF8')) AND u.subject=$3`
	var raw []byte
	var err error
	if put == nil {
		err = s.db.QueryRowContext(ctx, `SELECT d.interop_config FROM agent_definitions d,users u`+creator,
			agentID, owner.TenantID, owner.UserID).Scan(&raw)
	} else {
		payload, e := json.Marshal(policy)
		if e != nil {
			return zero, e
		}
		err = s.db.QueryRowContext(ctx, `UPDATE agent_definitions d SET interop_config=$4::jsonb,updated_at=now() FROM users u`+creator+` RETURNING d.interop_config`,
			agentID, owner.TenantID, owner.UserID, string(payload)).Scan(&raw)
	}
	if err != nil {
		return zero, interopAccessError(err)
	}
	return decodeInteropPolicy(raw)
}

func interopAccessError(err error) error {
	if errors.Is(err, sql.ErrNoRows) || errors.Is(err, registry.ErrNotFound) {
		return api.ErrForbidden
	}
	return err
}

func interopEnabled(c interop.Config, protocol string) bool {
	return protocol == "mcp" && c.MCPServerEnabled || protocol == "a2a" && c.A2AEnabled
}

// interopAccess checks the current Agent binding and, for a business caller,
// the application allowlist. Long-lived streams recheck without spending
// another request. No external input can select a separate rate bucket.
func (s *service) interopAccess(ctx context.Context, owner api.Scope, agentID, appID, protocol string, charge bool) (interop.Config, error) {
	var zero interop.Config
	app, business := strings.CutPrefix(owner.TenantID, "app.")
	if owner.Validate() != nil || !api.ValidAgentID(agentID) || (business && (!validAppID(appID) || appID != app)) || (!business && appID != "") {
		return zero, api.ErrForbidden
	}
	if s.db != nil {
		return s.postgresInteropAccess(ctx, owner, agentID, appID, protocol, charge)
	}
	if s.agents == nil {
		return zero, errWorkbenchUnavailable
	}
	if _, err := s.agents.Resolve(ctx, owner, agentID, 0); err != nil {
		return zero, interopAccessError(err)
	}
	var override *interop.Config
	if business {
		if err := s.authorizeAppAgent(ctx, owner, agentID); err != nil {
			return zero, err
		}
		override = s.tenantApps.apps[appID].settings.InteropConfig
	}
	m := &s.interopPolicy
	m.mu.Lock()
	defer m.mu.Unlock()
	c, err := m.configs[agentID].Normalize()
	if err != nil {
		return zero, api.ErrForbidden
	}
	globalRPM := c.RateLimitRPM
	if override != nil {
		c = c.Narrow(*override)
	}
	if !interopEnabled(c, protocol) {
		return zero, api.ErrForbidden
	}
	if charge && !m.charge(agentID, appID, globalRPM, c.RateLimitRPM, time.Now().Unix()/60) {
		return zero, api.ErrQuotaExceeded
	}
	return c, nil
}

// Called under mu. Check both buckets before committing either charge.
func (m *interopPolicyStore) charge(agent, app string, globalRPM, appRPM int, minute int64) bool {
	if m.limits == nil {
		m.limits = make(map[interopBucket]interopWindow)
	}
	global, local := interopBucket{agent, ""}, interopBucket{agent, app}
	next := func(k interopBucket) interopWindow {
		w := m.limits[k]
		if w.minute < minute {
			w = interopWindow{minute: minute}
		}
		w.used++
		return w
	}
	g, l := next(global), next(local)
	if g.used > globalRPM || app != "" && l.used > appRPM {
		return false
	}
	m.limits[global] = g
	if app != "" {
		m.limits[local] = l
	}
	return true
}

func (s *service) postgresInteropAccess(ctx context.Context, owner api.Scope, agentID, appID, protocol string, charge bool) (interop.Config, error) {
	var zero interop.Config
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return zero, err
	}
	defer tx.Rollback()
	var raw []byte
	err = tx.QueryRowContext(ctx, `SELECT d.interop_config FROM agent_definitions d
		JOIN user_agent_bindings b ON b.agent_id=d.id AND b.enabled
		JOIN users u ON u.id=b.user_id LEFT JOIN users creator ON creator.id=d.owner_user_id
		WHERE d.id=$1 AND d.status='ACTIVE' AND u.tenant_id=sha256(convert_to($2,'UTF8')) AND u.subject=$3
		AND (d.visibility='SYSTEM' OR creator.id=u.id OR (d.visibility='PUBLIC' AND creator.tenant_id=u.tenant_id))
		FOR SHARE OF d,b`, agentID, owner.TenantID, owner.UserID).Scan(&raw)
	if err != nil {
		return zero, interopAccessError(err)
	}
	c, err := decodeInteropPolicy(raw)
	if err != nil {
		return zero, err
	}
	globalRPM := c.RateLimitRPM
	if appID != "" {
		var override []byte
		err = tx.QueryRowContext(ctx, `SELECT interop_config FROM tenant_apps
			WHERE id=$1 AND status='ACTIVE' AND allowed_agent_ids ? $2 FOR SHARE`, appID, agentID).Scan(&override)
		if err != nil {
			return zero, interopAccessError(err)
		}
		if override != nil {
			o, e := decodeInteropPolicy(override)
			if e != nil {
				return zero, e
			}
			c = c.Narrow(o)
		}
	}
	if !interopEnabled(c, protocol) {
		return zero, api.ErrForbidden
	}
	if charge {
		if err := chargeInterop(ctx, tx, agentID, "", globalRPM); err != nil {
			return zero, err
		}
		if appID != "" {
			if err := chargeInterop(ctx, tx, agentID, appID, c.RateLimitRPM); err != nil {
				return zero, err
			}
		}
	}
	if err := tx.Commit(); err != nil {
		return zero, err
	}
	return c, nil
}

func chargeInterop(ctx context.Context, tx *sql.Tx, agentID, appID string, rpm int) error {
	res, err := tx.ExecContext(ctx, `INSERT INTO interop_rate_limits AS l(agent_id,app_id,window_start,used)
		VALUES($1,$2,date_trunc('minute',transaction_timestamp()),1)
		ON CONFLICT(agent_id,app_id) DO UPDATE SET
		used=CASE WHEN l.window_start<excluded.window_start THEN 1 ELSE l.used+1 END,
		window_start=greatest(l.window_start,excluded.window_start)
		WHERE l.window_start<excluded.window_start OR l.used<$3`, agentID, appID, rpm)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return api.ErrQuotaExceeded
	}
	return nil
}
