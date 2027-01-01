package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"slices"
	"sync"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/plugin/extension"
)

// MemoryMCPHub is also used by standalone gateways without an extension store.
type MemoryMCPHub struct {
	mu      sync.RWMutex
	records map[api.Scope]map[string]MCPRegistration
}

func (m *MemoryMCPHub) RegisterMCP(ctx context.Context, owner api.Scope, record MCPRegistration) error {
	if err := owner.Validate(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if m.records == nil {
		m.records = make(map[api.Scope]map[string]MCPRegistration)
	}
	if m.records[owner] == nil {
		m.records[owner] = make(map[string]MCPRegistration)
	}
	record.AgentIDs = slices.Clone(record.AgentIDs)
	if prior := m.records[owner][record.ServerID]; prior.Generation != "" && record.Generation != "" &&
		prior.Endpoint == record.Endpoint && slices.Equal(prior.AgentIDs, record.AgentIDs) {
		record.Generation = prior.Generation
	}
	m.records[owner][record.ServerID] = record
	return nil
}

func (m *MemoryMCPHub) RemoveMCP(ctx context.Context, owner api.Scope, server string) error {
	if err := owner.Validate(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	delete(m.records[owner], server)
	if len(m.records[owner]) == 0 {
		delete(m.records, owner)
	}
	return nil
}

func (m *MemoryMCPHub) ListMCP(ctx context.Context, owner api.Scope) ([]MCPRegistration, error) {
	if err := owner.Validate(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var records []MCPRegistration
	for _, record := range m.records[owner] {
		record.AgentIDs = slices.Clone(record.AgentIDs)
		records = append(records, record)
	}
	return records, nil
}

// Bind the authenticated owner on the exact transaction used by the query.
// A missing or erasing owner binds the empty value, never a previous scope.
// Keep all application predicates, including before the optional RLS rollout.
func (p *postgres) beginMCP(ctx context.Context, owner api.Scope, readOnly bool) (*sql.Tx, error) {
	if err := owner.Validate(); err != nil {
		return nil, err
	}
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted, ReadOnly: readOnly})
	if err != nil {
		return nil, fmt.Errorf("begin MCP owner transaction: %w", err)
	}
	var effective bool
	err = tx.QueryRowContext(ctx, `SELECT set_config('lamp.mcp_owner_id', coalesce((
		SELECT id::text FROM users WHERE tenant_id=sha256(convert_to($1,'UTF8'))
		AND subject=$2 AND NOT erasing), ''), true) IS NOT NULL
		AND (NOT relrowsecurity OR pg_catalog.row_security_active(oid))
		FROM pg_catalog.pg_class WHERE oid='owner_mcp_servers'::regclass`,
		owner.TenantID, owner.UserID).Scan(&effective)
	if err != nil || !effective {
		_ = tx.Rollback()
		if err != nil {
			return nil, fmt.Errorf("bind MCP owner: %w", err)
		}
		return nil, fmt.Errorf("MCP role bypasses active row security: %w", api.ErrForbidden)
	}
	return tx, nil
}

func (p *postgres) RegisterMCP(ctx context.Context, owner api.Scope, record MCPRegistration) error {
	agents, err := json.Marshal(append([]string{}, record.AgentIDs...))
	if err != nil {
		return err
	}
	tx, err := p.beginMCP(ctx, owner, false)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `INSERT INTO owner_mcp_servers AS prior (user_id,server_id,endpoint,agent_ids,generation)
		SELECT id,$3,$4,$5::jsonb,NULLIF($6,'')::uuid FROM users WHERE tenant_id=sha256(convert_to($1,'UTF8')) AND subject=$2 AND NOT erasing
		ON CONFLICT(user_id,server_id) DO UPDATE SET endpoint=EXCLUDED.endpoint, agent_ids=EXCLUDED.agent_ids,
		generation=CASE WHEN prior.generation IS NOT NULL AND EXCLUDED.generation IS NOT NULL AND
			prior.endpoint=EXCLUDED.endpoint AND prior.agent_ids=EXCLUDED.agent_ids
			THEN prior.generation ELSE EXCLUDED.generation END`,
		owner.TenantID, owner.UserID, record.ServerID, record.Endpoint, string(agents), record.Generation)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return api.ErrForbidden
	}
	return tx.Commit()
}

func (p *postgres) RemoveMCP(ctx context.Context, owner api.Scope, server string) error {
	tx, err := p.beginMCP(ctx, owner, false)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `DELETE FROM owner_mcp_servers s USING users u
		WHERE u.id=s.user_id AND u.tenant_id=sha256(convert_to($1,'UTF8')) AND u.subject=$2 AND NOT u.erasing AND s.server_id=$3`,
		owner.TenantID, owner.UserID, server)
	if err != nil {
		return err
	}
	return tx.Commit()
}

func (p *postgres) ListMCP(ctx context.Context, owner api.Scope) ([]MCPRegistration, error) {
	tx, err := p.beginMCP(ctx, owner, true)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, `SELECT s.server_id,s.endpoint,s.agent_ids,coalesce(s.generation::text,'') FROM owner_mcp_servers s
		JOIN users u ON u.id=s.user_id WHERE u.tenant_id=sha256(convert_to($1,'UTF8')) AND u.subject=$2 AND NOT u.erasing
		ORDER BY s.server_id`, owner.TenantID, owner.UserID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var records []MCPRegistration
	for rows.Next() {
		var record MCPRegistration
		var agents []byte
		if err := rows.Scan(&record.ServerID, &record.Endpoint, &agents, &record.Generation); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(agents, &record.AgentIDs); err != nil {
			return nil, err
		}
		records = append(records, record)
	}
	return records, rows.Err()
}

func (m *memory) FindAgentPackages(ctx context.Context, tenant string, agents, packages []string) ([]string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	found := map[string]bool{}
	for _, agent := range agents {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		installed := m.packages[extension.Scope{TenantID: tenant, AgentID: agent}]
		for _, id := range packages {
			if _, ok := installed[id]; ok {
				found[id] = true
			}
		}
	}
	var ids []string
	for id := range found {
		ids = append(ids, id)
	}
	return ids, nil
}

func (p *postgres) FindAgentPackages(ctx context.Context, tenant string, agents, packages []string) ([]string, error) {
	if len(agents) == 0 || len(packages) == 0 {
		return nil, ctx.Err()
	}
	agentJSON, err := json.Marshal(agents)
	if err != nil {
		return nil, err
	}
	packageJSON, err := json.Marshal(packages)
	if err != nil {
		return nil, err
	}
	rows, err := p.db.QueryContext(ctx, `SELECT DISTINCT package_id FROM extension_packages
		WHERE tenant_id=$1 AND scope_kind='agent'
		AND scope_id IN (SELECT jsonb_array_elements_text($2::jsonb))
		AND package_id IN (SELECT jsonb_array_elements_text($3::jsonb))`, tenant, string(agentJSON), string(packageJSON))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}
