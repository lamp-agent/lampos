BEGIN;
SET LOCAL lock_timeout = '5s';
-- An older binary cannot enforce shadow provenance. Drain and erase first.
DO $$ BEGIN
 IF EXISTS(SELECT FROM users WHERE is_synthetic) OR EXISTS(SELECT FROM tenant_apps WHERE is_synthetic) THEN
  RAISE EXCEPTION 'erase synthetic compartments before rolling back drill isolation';
 END IF;
END $$;
CREATE OR REPLACE FUNCTION lamp_capture_run_outbox() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    target record;
    kind text;
    body jsonb;
    answer record;
    source_room record;
    trigger_message text := COALESCE(NEW.trigger_external_message_id,'');
BEGIN
    IF NEW.run_kind='MEMORY_WEAVE' THEN RETURN NULL; END IF;
    SELECT s.app_id,s.external_session_key,s.agent_id,s.dot_id,s.parent_session_id,s.spawned_from_event_id,a.webhook_url,COALESCE(src.bot_hop_count,0)+1 AS next_hop
      INTO target FROM sessions s JOIN tenant_apps a ON a.id=s.app_id
      LEFT JOIN session_events src ON src.session_id=s.id AND src.seq_no=NEW.origin_event_seq
      WHERE s.id=NEW.session_id AND a.status='ACTIVE' AND a.webhook_url<>'';
    IF NOT FOUND THEN RETURN NULL; END IF;
    body := jsonb_build_object('status',NEW.status,'bot_hop_count',target.next_hop);
    IF target.external_session_key IS NULL THEN
        -- Each delegation edge references its committed source event in the
        -- parent. Use that immutable chain even after the parent has advanced
        -- to another message; do not guess from its latest active run.
        WITH RECURSIVE ancestors(id,parent_session_id,origin,room,source) AS (
            SELECT p.id,p.parent_session_id,p.spawned_from_event_id,p.external_session_key,target.spawned_from_event_id
            FROM sessions p WHERE p.id=target.parent_session_id AND p.dot_id=target.dot_id AND p.app_id=target.app_id
            UNION ALL
            SELECT p.id,p.parent_session_id,p.spawned_from_event_id,p.external_session_key,a.origin
            FROM ancestors a JOIN sessions p ON p.id=a.parent_session_id AND p.dot_id=target.dot_id AND p.app_id=target.app_id
            WHERE a.room IS NULL
        )
        SELECT a.room,e.external_message_id,e.bot_hop_count+1 AS next_hop INTO source_room
        FROM ancestors a JOIN session_events e ON e.session_id=a.id AND e.id=a.source WHERE a.room IS NOT NULL;
        IF NOT FOUND THEN RAISE EXCEPTION 'missing delegated external session correlation'; END IF;
        target.external_session_key:=source_room.room;
        target.next_hop:=source_room.next_hop;
        trigger_message:=COALESCE(source_room.external_message_id,'');
        body:=body||jsonb_build_object('delegated',true,'parent_session_id',target.parent_session_id,'bot_hop_count',target.next_hop);
    END IF;
    CASE NEW.status
      WHEN 'COMPLETED' THEN
        kind := CASE WHEN NEW.origin IN ('PROACTIVE_CRON','PROACTIVE_EVENT_BATCH') THEN 'proactive.message' ELSE 'run.completed' END;
        SELECT e.id,e.text_content,e.external_message_id,e.bot_hop_count
          INTO answer FROM run_stream_events j JOIN session_events e
          ON e.session_id=j.session_id AND e.id=CASE WHEN pg_input_is_valid(j.data->>'event_id','uuid') THEN (j.data->>'event_id')::uuid END AND e.role='assistant'
          WHERE j.session_id=NEW.session_id AND j.run_id=NEW.id AND j.event_type='turn.completed'
          ORDER BY j.seq_no DESC LIMIT 1;
        IF FOUND THEN
          body := body || jsonb_strip_nulls(jsonb_build_object('event_id',answer.id,'text',answer.text_content,
              'external_message_id',answer.external_message_id,'bot_hop_count',GREATEST(target.next_hop,answer.bot_hop_count)));
        END IF;
      WHEN 'FAILED' THEN kind:='run.failed'; body:=body||jsonb_build_object('code',NEW.last_error);
      WHEN 'QUARANTINED_POISON_PILL' THEN kind:='run.failed'; body:=body||jsonb_build_object('code','poison_pill');
      WHEN 'CANCELED' THEN kind:='run.canceled';
      WHEN 'WAITING_USER_INPUT' THEN kind:='interaction.ask_user'; body:=body||COALESCE(NULLIF(NEW.checkpoint->'interaction','null'::jsonb),'{}'::jsonb);
      WHEN 'WAITING_APPROVAL' THEN kind:='interaction.hitl_required'; body:=body||COALESCE(NULLIF(NEW.checkpoint->'interaction','null'::jsonb),'{}'::jsonb);
    END CASE;
    INSERT INTO outbox_events(app_id,agent_id,session_id,external_session_key,trigger_external_message_id,run_id,event_type,payload,endpoint)
      VALUES(target.app_id,target.agent_id,NEW.session_id,target.external_session_key,trigger_message,NEW.id,kind,body,target.webhook_url);
    RETURN NULL;
END $$;

DROP TRIGGER live_evolution_source ON evolution_observation_inbox;
DROP TRIGGER live_evolution_source ON friction_signals;
DROP TRIGGER live_evolution_source ON evolution_run_outcomes;
DROP FUNCTION lamp_only_live_evolution_run();
DROP TABLE drill_intercepted_calls,drill_webhook_receipts;
DROP FUNCTION lamp_guard_drill_receipt();
DROP TRIGGER stamp_drill_compartment ON outbox_events;
ALTER TABLE outbox_events DROP COLUMN deferred_attempts;
ALTER TABLE outbox_events DROP COLUMN traffic_class, DROP COLUMN drill_id;
DROP TRIGGER stamp_drill_compartment ON agent_runs;
ALTER TABLE agent_runs DROP COLUMN traffic_class, DROP COLUMN drill_id;
DROP TRIGGER stamp_drill_compartment ON sessions;
ALTER TABLE sessions DROP COLUMN traffic_class, DROP COLUMN drill_id;
DROP TRIGGER stamp_drill_compartment ON tenant_apps;
ALTER TABLE tenant_apps DROP COLUMN is_synthetic, DROP COLUMN traffic_class, DROP COLUMN drill_id;
DROP TRIGGER stamp_drill_compartment ON users;
ALTER TABLE users DROP COLUMN is_synthetic, DROP COLUMN traffic_class, DROP COLUMN drill_id;
ALTER TABLE tenant_apps DROP CONSTRAINT tenant_apps_id_check, ADD CONSTRAINT tenant_apps_id_check CHECK(id ~ '^[a-z][a-z0-9-]{0,63}$');
DROP FUNCTION lamp_stamp_compartment();
DROP TRIGGER immutable_drill_swarm_edge ON swarm_members;
DROP TRIGGER immutable_drill_run_edge ON agent_run_edges;
DROP FUNCTION lamp_guard_drill_run_edge();
DROP TRIGGER immutable_dot_owner ON dots;
DROP FUNCTION lamp_guard_dot_owner();
DROP TRIGGER live_campaign_owner ON evolution_campaigns;
DROP FUNCTION lamp_guard_evolution_owner();
CREATE OR REPLACE FUNCTION lamp_expire_swarms(batch_limit integer) RETURNS integer LANGUAGE plpgsql AS $$
DECLARE g record; wakes int:=0;
BEGIN
 FOR g IN SELECT id FROM swarm_groups WHERE status='RUNNING' AND timeout_at<=clock_timestamp() ORDER BY timeout_at,id
 LIMIT greatest(0,least(batch_limit,256)) FOR UPDATE SKIP LOCKED
 LOOP IF lamp_resolve_swarm(g.id) THEN wakes:=wakes+1; END IF; END LOOP;
 RETURN wakes;
END $$;
DROP FUNCTION lamp_expire_swarms(integer,text,text,text);
DROP TABLE drill_compartments;
DROP FUNCTION lamp_guard_drill_retirement();
DROP FUNCTION lamp_drill_namespace(text,text);
UPDATE lamp_schema_version SET version=23 WHERE id=1 AND version=24;
COMMIT;
