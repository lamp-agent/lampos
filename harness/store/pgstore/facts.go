package pgstore

import (
	"context"
	"database/sql"
	"errors"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func (p *Postgres) MemoryGeneration(ctx context.Context, s harness.Session) (uint64, error) {
	var gen uint64
	err := p.db.QueryRowContext(ctx, `SELECT u.memory_gen FROM users u JOIN dots d ON d.user_id=u.id
		JOIN sessions s ON s.dot_id=d.id JOIN user_agent_bindings b ON b.user_id=u.id AND b.agent_id=s.agent_id AND b.enabled
		WHERE u.tenant_id=$1 AND u.subject=$2 AND NOT u.erasing AND s.id=$3 AND s.dot_id=$4 AND s.agent_id=$5
		AND s.status='ACTIVE' AND s.topology='DIRECT' AND s.lineage_revision=$6`,
		contracts.TenantDigest(s.Owner.TenantID), s.Owner.UserID, s.ID, s.DotID, s.AgentID, s.LineageRevision).Scan(&gen)
	return gen, pgError(err)
}

func (p *Postgres) Put(ctx context.Context, f harness.Memory) error {
	if err := contracts.ValidateFact(f); err != nil {
		return err
	}
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var dot string
	// Serialize with consolidation and weaver writes before taking a fact lock.
	if err := tx.QueryRowContext(ctx, pgOwnedDot+" AND d.id=$3 FOR NO KEY UPDATE OF u", contracts.TenantDigest(f.Owner.TenantID), f.Owner.UserID, f.DotID).Scan(&dot); err != nil {
		return pgError(err)
	}
	if f.SourceSessionID != "" {
		source, err := pgSession(ctx, tx, f.Owner, f.SourceSessionID, " FOR SHARE")
		if err != nil {
			return err
		}
		page, err := pgEventPage(ctx, tx, source, f.SourceStart-1, false, 1)
		if err != nil {
			return err
		}
		if err := contracts.CheckFactOrigin(f, source, page); err != nil {
			return err
		}
	}
	// Conditional conflict updates prevent reassigning a fact to another Dot.
	// Editing a fact invalidates any vector derived from its previous contents.
	var id string
	err = tx.QueryRowContext(ctx, `INSERT INTO memories(id,dot_id,content,scope,agent_id,source_session_id,source_start_seq,source_end_seq,normalized_search)
		VALUES($1,$2,$3,$4,NULLIF($5,''),$6,NULLIF($7::bigint,0),NULLIF($7::bigint,0),$8)
		ON CONFLICT(id) DO UPDATE SET content=EXCLUDED.content,normalized_search=EXCLUDED.normalized_search,
		embedding=CASE WHEN memories.content=EXCLUDED.content THEN memories.embedding END
		WHERE memories.superseded_at IS NULL AND memories.dot_id=EXCLUDED.dot_id AND memories.scope=EXCLUDED.scope
		AND memories.agent_id IS NOT DISTINCT FROM EXCLUDED.agent_id
		AND memories.source_session_id IS NOT DISTINCT FROM EXCLUDED.source_session_id
		AND memories.source_start_seq IS NOT DISTINCT FROM EXCLUDED.source_start_seq
		AND memories.source_end_seq IS NOT DISTINCT FROM EXCLUDED.source_end_seq
		RETURNING id`, f.ID, dot, f.Fact, f.Scope, f.AgentID, nilID(f.SourceSessionID), f.SourceStart, strings.Join(memory.LexicalTerms(f.Fact), " ")).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return api.ErrConflict
	}
	if err != nil {
		return pgError(err)
	}
	return pgError(tx.Commit())
}

func (p *Postgres) SearchAgent(ctx context.Context, o api.Scope, dotID, agentID string, includeGlobal bool, query string) ([]harness.Memory, error) {
	if !api.ValidAgentID(agentID) {
		return nil, api.ErrInvalid
	}
	if err := o.Validate(); err != nil {
		return nil, err
	}
	if !contracts.ValidID(dotID) {
		return nil, contracts.ErrNotFound
	}
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	// strpos performs a literal match, including SQL wildcard characters.
	rows, err := tx.QueryContext(ctx, `SELECT m.id,m.content,m.scope,m.agent_id FROM dots d LEFT JOIN memories m
		ON m.dot_id=d.id AND m.superseded_at IS NULL AND strpos(m.content,$4)>0 AND (($6 AND m.scope='USER_GLOBAL') OR (m.scope='AGENT_SCOPED' AND m.agent_id=$7))
	 WHERE d.id=(`+pgOwnedDot+`) AND d.id=$3 ORDER BY m.id LIMIT $5`,
		contracts.TenantDigest(o.TenantID), o.UserID, dotID, query, contracts.MemorySearchLimit, includeGlobal, agentID)
	if err != nil {
		return nil, pgError(err)
	}
	defer rows.Close()
	out := make([]harness.Memory, 0)
	owned := false
	for rows.Next() {
		owned = true
		var id, content, scope, agent sql.NullString
		if err := rows.Scan(&id, &content, &scope, &agent); err != nil {
			return nil, err
		}
		if id.Valid {
			out = append(out, harness.Memory{ID: id.String, Owner: o, DotID: dotID, Fact: content.String, Scope: scope.String, AgentID: agent.String})
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if !owned {
		return nil, contracts.ErrNotFound
	}
	ids := make([]string, len(out))
	for i := range out {
		ids[i] = out[i].ID
	}
	citations, err := memory.ReadQueryCitations(ctx, tx, o, ids, query)
	if err != nil {
		return nil, err
	}
	for i := range out {
		out[i].Citation = citations[out[i].ID]
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return out, nil
}
