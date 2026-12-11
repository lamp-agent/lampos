package store

import (
	"context"
	"encoding/json"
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
	m.records[owner][record.ServerID] = record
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

func (p *postgres) RegisterMCP(ctx context.Context, owner api.Scope, record MCPRegistration) error {
	if err := owner.Validate(); err != nil {
		return err
	}
	agents, err := json.Marshal(append([]string{}, record.AgentIDs...))
	if err != nil {
		return err
	}
	result, err := p.db.ExecContext(ctx, `INSERT INTO owner_mcp_servers (user_id,server_id,endpoint,agent_ids)
		SELECT id,$3,$4,$5::jsonb FROM users WHERE tenant_id=sha256(convert_to($1,'UTF8')) AND subject=$2 AND NOT erasing
		ON CONFLICT(user_id,server_id) DO UPDATE SET endpoint=EXCLUDED.endpoint, agent_ids=EXCLUDED.agent_ids`,
		owner.TenantID, owner.UserID, record.ServerID, record.Endpoint, string(agents))
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err == nil && n == 0 {
		return api.ErrForbidden
	}
	return err
}

func (p *postgres) ListMCP(ctx context.Context, owner api.Scope) ([]MCPRegistration, error) {
	if err := owner.Validate(); err != nil {
		return nil, err
	}
	rows, err := p.db.QueryContext(ctx, `SELECT s.server_id,s.endpoint,s.agent_ids FROM owner_mcp_servers s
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
		if err := rows.Scan(&record.ServerID, &record.Endpoint, &agents); err != nil {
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
