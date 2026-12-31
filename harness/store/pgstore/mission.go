package pgstore

import (
	"context"
	"encoding/json"

	"github.com/lamp-agent/lampos/harness/store/contracts"
	"github.com/lib/pq"
)

// Limit authorized runs first. Each projection is an indexed lookup in the
// same database snapshot, so a busy session cannot evict another actor's rows.
const missionSQL = `WITH allowed AS MATERIALIZED (
 SELECT agent FROM tenant_apps a CROSS JOIN LATERAL jsonb_array_elements_text(a.allowed_agent_ids) agent
 WHERE a.id=$3 AND a.status='ACTIVE' AND agent=ANY($7)
), system_children AS NOT MATERIALIZED (
 SELECT c.id AS session_id FROM sessions c
 JOIN sessions s ON s.id=c.parent_session_id AND s.dot_id=c.dot_id AND s.status='ACTIVE'
 JOIN session_events e ON e.session_id=s.id AND e.id=c.spawned_from_event_id
 JOIN dots dot ON dot.id=c.dot_id JOIN users viewer ON viewer.id=dot.user_id
 JOIN user_agent_bindings b ON b.user_id=dot.user_id AND b.agent_id=s.agent_id AND b.enabled
 JOIN agent_definitions d ON d.id=s.agent_id AND d.status='ACTIVE'
 LEFT JOIN users creator ON creator.id=d.owner_user_id
 JOIN agent_versions active ON active.agent_id=s.agent_id AND active.version=d.latest_version ` + sessionPinJoin + `
 CROSS JOIN LATERAL (SELECT CASE WHEN c.specialist_version=0 THEN ARRAY[c.agent_id::text,c.agent_id||'@stable']
    ELSE ARRAY[c.agent_id||'@v'||c.specialist_version::text] END AS refs) channels
 WHERE c.dot_id=(` + pgOwnedDot + `) AND c.agent_id LIKE 'sys.%' AND c.status='ACTIVE'
 AND (d.visibility='SYSTEM' OR d.owner_user_id=viewer.id OR (d.visibility='PUBLIC' AND creator.tenant_id=viewer.tenant_id))
 AND ((c.app_id IS NULL AND s.app_id IS NULL AND $3='') OR (c.app_id=$3 AND s.app_id=$3 AND s.agent_id IN (SELECT agent FROM allowed)))
 AND (c.specialist_version=0 OR EXISTS(SELECT 1 FROM platform_agent_releases pr JOIN agent_versions v USING(agent_id,version)
     WHERE pr.agent_id=c.agent_id AND pr.version=c.specialist_version AND NOT v.rolled_back AND v.lifecycle_state IN ('ACTIVE','ARCHIVED')))
 AND e.seq_no<=coalesce(s.active_head_seq_no,s.last_seq_no)
 AND (e.seq_no>=s.tail_start_seq_no OR EXISTS(SELECT FROM session_event_segments seg WHERE seg.view_session_id=s.id
    AND seg.source_session_id=s.id AND e.seq_no BETWEEN seg.first_seq AND seg.last_seq))
 AND active.handoff_agent_ids ?| channels.refs AND coalesce(pin.handoff_agent_ids,active.handoff_agent_ids) ?| channels.refs
), picked AS MATERIALIZED (
 SELECT r.id,r.session_id,r.user_id,r.status,r.checkpoint_step,(CASE WHEN lamp_mission_bucket(r.status)=2 THEN r.updated_at ELSE r.created_at END) AS ordered_at,r.updated_at,r.observed_tokens,
  r.run_overrides,s.delegation_ceiling,s.title,s.agent_id,
  CASE WHEN r.canary_baseline_epoch IS NOT NULL THEN r.agent_version ELSE s.evolution_version END AS evolution_version,
  s.specialist_version,s.topology,s.lineage_revision,s.tail_start_seq_no,coalesce(s.active_head_seq_no,s.last_seq_no) AS head,
  r.input#>>'{edge_workspace,target_edge_device_id}' AS device,r.input#>>'{edge_workspace,target_mount_id}' AS mount,
  CASE WHEN r.status IN ('WAITING_APPROVAL','WAITING_USER_INPUT') AND nullif(r.checkpoint->'interaction_decision','null') IS NULL
   THEN r.checkpoint->'interaction' END AS interaction,lamp_mission_bucket(r.status) AS bucket
 FROM agent_runs r JOIN sessions s ON s.dot_id=r.dot_id AND s.id=r.session_id
 WHERE r.dot_id=(` + pgOwnedDot + `) AND r.origin='USER_TURN' AND s.status='ACTIVE'
 AND (s.agent_id NOT LIKE 'sys.%' OR s.id IN (SELECT session_id FROM system_children))
 AND (($3='' AND s.app_id IS NULL) OR
 ($3<>'' AND s.app_id=$3 AND (s.agent_id LIKE 'sys.%' OR s.agent_id IN (SELECT agent FROM allowed)) AND r.input#>>'{participant,actor_id}'=$4
 AND ($5='' OR r.input#>>'{participant,actor_type}'=$5) AND EXISTS (
  WITH RECURSIVE ancestors AS (
   SELECT s.parent_session_id AS parent,s.external_session_key AS room,s.agent_id AS agent,0 AS depth
   UNION ALL SELECT p.parent_session_id,p.external_session_key,p.agent_id,a.depth+1 FROM ancestors a JOIN sessions p
    ON p.id=a.parent AND p.dot_id=s.dot_id AND p.app_id=$3 AND p.status='ACTIVE' WHERE a.room IS NULL AND a.depth<32)
  SELECT FROM ancestors WHERE room IS NOT NULL AND ($6='' OR room=$6) AND agent IN (SELECT agent FROM allowed))))
 AND (lamp_mission_bucket(r.status)>$8 OR (lamp_mission_bucket(r.status)=$8 AND ((CASE WHEN lamp_mission_bucket(r.status)=2 THEN r.updated_at ELSE r.created_at END),r.id)<($9,$10::uuid)))
 ORDER BY lamp_mission_bucket(r.status),ordered_at DESC,r.id DESC LIMIT $11
)
SELECT p.id,p.session_id,p.agent_id,p.title,p.topology,p.status,p.checkpoint_step,p.updated_at,p.ordered_at,p.bucket,
 CASE WHEN $3='' THEN p.head ELSE 0 END,CASE WHEN $3='' THEN p.lineage_revision ELSE 0 END,
 p.observed_tokens,coalesce((p.run_overrides->>'max_run_tokens')::bigint,0),coalesce((p.delegation_ceiling->>'max_run_tokens')::bigint,0),coalesce(least(nullif((v.harness_defaults->>'max_run_tokens')::bigint,0),nullif((pin.harness_defaults->>'max_run_tokens')::bigint,0),nullif((specialist.harness_defaults->>'max_run_tokens')::bigint,0)),0),
 p.interaction,coalesce(pl.revision,0),pi.completed,pi.total,coalesce(g.id::text,''),coalesce(g.status,''),sm.members,
 coalesce(p.device,''),coalesce(p.mount,''),coalesce(ed.device_name,''),
 CASE WHEN p.device IS NOT NULL THEN CASE WHEN ed.online_mount_id=m.id AND ed.online_until>CURRENT_TIMESTAMP THEN 'ONLINE' ELSE 'OFFLINE' END
 WHEN $3='' AND v.sandbox_policy IN ('PERSONAL_COMPUTER','HYBRID_EDGE_CLOUD') AND coalesce(pin.sandbox_policy,v.sandbox_policy) IN ('PERSONAL_COMPUTER','HYBRID_EDGE_CLOUD') AND coalesce(specialist.sandbox_policy,v.sandbox_policy)=v.sandbox_policy THEN coalesce(cl.tier,'') ELSE '' END,
 cp.n,cp.files,cp.added,cp.deleted
 FROM picked p JOIN agent_versions v ON v.agent_id=p.agent_id AND v.lifecycle_state='ACTIVE'
 LEFT JOIN agent_versions specialist ON specialist.agent_id=p.agent_id AND specialist.version=p.specialist_version AND NOT specialist.rolled_back
 LEFT JOIN agent_versions pin ON pin.agent_id=p.agent_id AND pin.version=p.evolution_version AND NOT pin.rolled_back AND pin.lifecycle_state IN ('CANARY','ACTIVE','ARCHIVED')
 AND CASE WHEN $3<>'' THEN lamp_business_session_authorized(p.session_id)
 ELSE EXISTS(SELECT 1 FROM agent_definitions definition JOIN users creator ON creator.id=definition.owner_user_id
  JOIN users participant ON participant.id=p.user_id AND participant.tenant_id=creator.tenant_id WHERE definition.id=p.agent_id) END
 LEFT JOIN LATERAL (SELECT revision FROM session_plans WHERE session_id=p.session_id AND run_id=p.id ORDER BY revision DESC LIMIT 1) pl ON true
 CROSS JOIN LATERAL (SELECT count(*) FILTER(WHERE status='completed') AS completed,count(*) AS total FROM session_plan_items
   WHERE session_id=p.session_id AND run_id=p.id AND revision=pl.revision) pi
 LEFT JOIN LATERAL (SELECT id,status FROM swarm_groups WHERE parent_run_id=p.id ORDER BY parent_step_no DESC,parent_tool_call_id DESC LIMIT 1) g ON true
 CROSS JOIN LATERAL (SELECT jsonb_agg(jsonb_build_object('task_key',s.task_key,'target_agent_id',s.target_agent_id,
    'child_run_id',s.child_run_id,'status',s.status) ORDER BY s.position) AS members FROM swarm_members s WHERE s.swarm_group_id=g.id
    AND ((s.target_agent_id NOT LIKE 'sys.%' AND ($3='' OR s.target_agent_id IN (SELECT agent FROM allowed))) OR s.child_session_id IN (SELECT session_id FROM system_children))) sm
 LEFT JOIN edge_devices ed ON ed.id=p.device AND ed.user_id=p.user_id AND ed.status='ACTIVE' AND $3=''
 LEFT JOIN edge_workspace_mounts m ON m.id=p.mount AND m.device_id=ed.id AND m.status='ACTIVE'
 LEFT JOIN computer_cluster_sandboxes cl ON cl.owner_tenant=$12 AND cl.owner_user=$2 AND $3=''
 CROSS JOIN LATERAL (SELECT count(*) AS n,coalesce(sum(c.files_changed_count),0) AS files,
   coalesce(sum(c.lines_added),0) AS added,coalesce(sum(c.lines_deleted),0) AS deleted FROM workspace_checkpoints c
   WHERE c.user_id=p.user_id AND c.session_id=p.session_id AND c.run_id=p.id AND c.seq_no<=p.head AND
   (c.seq_no=0 OR c.seq_no>=p.tail_start_seq_no OR EXISTS (SELECT FROM session_event_segments t WHERE t.view_session_id=p.session_id
    AND c.seq_no BETWEEN t.first_seq AND t.last_seq))) cp
 ORDER BY p.bucket,p.ordered_at DESC,p.id DESC`

func (p *Postgres) Mission(ctx context.Context, q contracts.MissionQuery) (contracts.MissionSnapshot, error) {
	k, err := q.Key()
	if err != nil {
		return contracts.MissionSnapshot{}, err
	}
	if k.ID == "" {
		k.ID = "00000000-0000-0000-0000-000000000000"
		k.Bucket = -1
	}
	rows, err := p.db.QueryContext(ctx, missionSQL, contracts.TenantDigest(q.Owner.TenantID), q.Owner.UserID, q.App, q.Actor, q.ActorType, q.Room,
		pq.Array(q.Allowed), k.Bucket, k.Created, k.ID, contracts.MissionPageSize+1, q.Owner.TenantID)
	if err != nil {
		return contracts.MissionSnapshot{}, err
	}
	defer rows.Close()
	var picked []contracts.MissionRow
	for rows.Next() {
		var x contracts.MissionRow
		var cap, childCap, agentCap int64
		var interaction, members []byte
		err = rows.Scan(&x.ID, &x.Session, &x.Agent, &x.Title, &x.Topology, &x.Status, &x.Step, &x.Updated, &x.Key.Created, &x.Key.Bucket, &x.Head, &x.Lineage, &x.Used, &cap, &childCap, &agentCap,
			&interaction, &x.Plan.Revision, &x.Plan.Completed, &x.Plan.Total, &x.Swarm.ID, &x.Swarm.Status, &members, &x.Hands.Device, &x.Hands.Mount, &x.Hands.Name, &x.Hands.State,
			&x.Diff.Checkpoints, &x.Diff.Files, &x.Diff.Added, &x.Diff.Deleted)
		if err != nil {
			return contracts.MissionSnapshot{}, err
		}
		if len(interaction) > 0 {
			if err = json.Unmarshal(interaction, &x.Interaction); err != nil {
				return contracts.MissionSnapshot{}, err
			}
		}
		if len(members) > 0 {
			if err = json.Unmarshal(members, &x.Swarm.Members); err != nil {
				return contracts.MissionSnapshot{}, err
			}
		}
		x.Swarm.CountMembers()
		x.Quota = contracts.MissionMin(contracts.MissionMin(q.MaxRunTokens, cap), contracts.MissionMin(childCap, agentCap))
		x.Hands.Target = "CLOUD"
		if x.Hands.Device != "" {
			x.Hands.Target = "EDGE"
		}
		x.Key.ID = x.ID
		x.Key.Created = x.Key.Created.UTC()
		x.Updated = x.Updated.UTC()
		picked = append(picked, x)
	}
	if err = rows.Err(); err != nil {
		return contracts.MissionSnapshot{}, err
	}
	return contracts.MissionPage(q, picked), nil
}
