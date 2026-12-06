package storage

import (
	"context"
	"database/sql"
	"encoding/json"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/evolution"
)

var _ wire.BrowserWorkflowReader = (*Postgres)(nil)

// ListBrowserWorkflows reads the owner, latest proposal per digest and committed
// invocation counts in one snapshot. Only the public candidate metadata is
// projected. Neither private workflow manifests nor receipt bodies are loaded.
func (s *Postgres) ListBrowserWorkflows(ctx context.Context, o api.Scope, agent string) ([]wire.BrowserWorkflowStats, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	d, err := owned(ctx, tx, o, agent, false)
	if err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, `WITH latest AS (
		SELECT DISTINCT ON (c.synthesized_skill_digests->>0)
			c.synthesized_skill_digests->>0 AS digest, c.candidate_version AS version,
			c.mutation_diff->'browser_workflow' AS spec,
			CASE WHEN v.rolled_back THEN 'ROLLED_BACK' ELSE v.lifecycle_state END AS state
		FROM evolution_campaigns e
		JOIN evolution_candidates c ON c.campaign_id=e.id AND c.agent_id=e.agent_id
		JOIN evolution_browser_workflows w ON w.campaign_id=c.campaign_id AND w.ordinal=c.ordinal
		JOIN agent_versions v ON v.agent_id=c.agent_id AND v.version=c.candidate_version
		WHERE e.user_id=$1 AND e.agent_id=$2
		ORDER BY c.synthesized_skill_digests->>0, c.candidate_version DESC
	), recent AS (
		SELECT * FROM latest ORDER BY version DESC LIMIT 100
	)
	SELECT version,state,digest,spec->>'skill_name',spec->'target_domains',counts.hits,counts.drifts
	FROM recent
	CROSS JOIN LATERAL (
		SELECT count(*) FILTER (WHERE outcome='fast_success') AS hits,
			count(*) FILTER (WHERE outcome='dom_drift_fallback') AS drifts
		FROM browser_workflow_receipts r
		WHERE r.user_id=$1 AND r.agent_id=$2 AND r.skill_digest=recent.digest
	) counts
	ORDER BY version DESC`, d.user, agent)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []wire.BrowserWorkflowStats{}
	for rows.Next() {
		item := wire.BrowserWorkflowStats{AgentID: agent}
		var domains []byte
		if err = rows.Scan(&item.Version, &item.LifecycleState, &item.SkillDigest, &item.SkillName, &domains, &item.FastSuccess, &item.DriftFallback); err != nil {
			return nil, err
		}
		if err = json.Unmarshal(domains, &item.TargetDomains); err != nil {
			return nil, err
		}
		if n := item.FastSuccess + item.DriftFallback; n > 0 {
			rate := float64(item.FastSuccess) / float64(n)
			item.FastPathHitRate = &rate
		}
		items = append(items, item)
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	return items, tx.Commit()
}
