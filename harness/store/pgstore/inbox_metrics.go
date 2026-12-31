package pgstore

import (
	"context"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

// Use the same expiry and execution projections as the visible inbox. A
// single statement takes one timestamp for expiry and the complete cohort,
// even when there are many pages. No preview or event content leaves SQL.
const inboxMetricsSQL = `WITH classified AS (
 SELECT action_kind, ` + pgInboxStatus + ` AS decision, ` + pgInboxExecution + ` AS execution,
  COALESCE(draft_payload#>>'{calendar,slot_conflict}'='true',false) AS conflict
 FROM proactive_inbox_items i
 WHERE tenant_id=$1 AND user_id=$2
 AND created_at BETWEEN statement_timestamp()-$4::bigint*interval '1 second' AND statement_timestamp()
 AND EXISTS (
  SELECT FROM users u JOIN dots d ON d.user_id=u.id
  JOIN sessions s ON s.dot_id=d.id
  JOIN agent_definitions a ON a.id=s.agent_id
  JOIN user_agent_bindings b ON b.user_id=u.id AND b.agent_id=a.id
  LEFT JOIN users creator ON creator.id=a.owner_user_id
  WHERE u.tenant_id=$3 AND u.subject=$2 AND NOT u.erasing AND u.traffic_class='LIVE'
   AND s.id::text=i.session_id AND s.agent_id=i.agent_id AND s.status='ACTIVE'
   AND s.app_id IS NULL AND s.traffic_class='LIVE' AND s.agent_id NOT LIKE 'sys.%'
   AND a.status='ACTIVE' AND b.enabled
   AND (a.visibility='SYSTEM' OR a.owner_user_id=u.id OR
       a.visibility='PUBLIC' AND creator.tenant_id=u.tenant_id AND NOT creator.erasing)
 )
), counts AS (
 SELECT action_kind,decision,execution,conflict,count(*) AS n FROM classified GROUP BY 1,2,3,4
)
SELECT t.as_of,COALESCE(c.action_kind,''),COALESCE(c.decision,''),COALESCE(c.execution,''),
 COALESCE(c.conflict,false),COALESCE(c.n,0)
 FROM (VALUES (statement_timestamp())) t(as_of) LEFT JOIN counts c ON true`

func (p *Postgres) InboxMetrics(ctx context.Context, owner api.Scope) (api.InboxMetrics, error) {
	var metrics api.InboxMetrics
	if err := contracts.CheckMetricsOwner(owner); err != nil {
		return metrics, err
	}
	rows, err := p.db.QueryContext(ctx, inboxMetricsSQL, owner.TenantID, owner.UserID, contracts.TenantDigest(owner.TenantID), int64(contracts.InboxMetricsWindow/time.Second))
	if err != nil {
		return metrics, pgError(err)
	}
	defer rows.Close()
	var asOf time.Time
	for rows.Next() {
		var g contracts.InboxGroup
		var n int64
		if err := rows.Scan(&asOf, &g.Action, &g.Status, &g.Execution, &g.Conflict, &n); err != nil {
			return api.InboxMetrics{}, pgError(err)
		}
		if n > 0 {
			if err := g.Count(&metrics, n); err != nil {
				return api.InboxMetrics{}, err
			}
		}
	}
	if err := rows.Err(); err != nil {
		return api.InboxMetrics{}, pgError(err)
	}
	return contracts.FinishInboxMetrics(metrics, asOf), nil
}
