BEGIN;

DO $downgrade$
BEGIN
LOCK TABLE outbox_events IN ACCESS EXCLUSIVE MODE;
 IF EXISTS(SELECT FROM outbox_events WHERE event_type='proactive.message') THEN
   RAISE EXCEPTION 'cannot discard proactive notification history' USING ERRCODE='55000';
 END IF;
ALTER TABLE outbox_events DROP CONSTRAINT outbox_events_event_type_check, ADD CONSTRAINT outbox_events_event_type_check CHECK (event_type IN ('run.completed','run.failed','run.canceled','interaction.ask_user','interaction.hitl_required'));
CREATE OR REPLACE FUNCTION lamp_capture_run_outbox() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    target record;
    kind text;
    body jsonb;
    answer record;
    source_room record;
    trigger_message text := COALESCE(NEW.trigger_external_message_id,'');
BEGIN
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
        kind := 'run.completed';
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
END
$downgrade$;

DO $downgrade$
BEGIN
LOCK TABLE memories,memory_weave_plans,episodic_digests,user_core_memory_blocks IN ACCESS EXCLUSIVE MODE;
    IF EXISTS(SELECT 1 FROM memories WHERE superseded_at IS NOT NULL OR source_session_id IS NOT NULL)
        OR EXISTS(SELECT 1 FROM memory_weave_plans) OR EXISTS(SELECT 1 FROM episodic_digests)
        OR EXISTS(SELECT 1 FROM user_core_memory_blocks) THEN
        RAISE EXCEPTION 'cannot discard temporal memory lineage or personal profile data' USING ERRCODE='55000';
    END IF;
DROP TABLE memory_weave_plans,episodic_digests,user_core_memory_blocks;
ALTER TABLE memories DROP COLUMN search_tokens, DROP COLUMN normalized_search, DROP COLUMN source_seq_range,
    DROP COLUMN source_start_seq, DROP COLUMN source_end_seq, DROP COLUMN source_session_id,
    DROP COLUMN superseded_by_id, DROP COLUMN retraction_reason, DROP COLUMN superseded_at, DROP COLUMN valid_from;
END
$downgrade$;

DO $downgrade$
BEGIN
LOCK TABLE agent_runs,sessions IN ACCESS EXCLUSIVE MODE;
 IF EXISTS(SELECT FROM agent_runs WHERE origin<>'USER_TURN' OR status='WAITING_TIMER') OR EXISTS(SELECT FROM sessions WHERE last_weaved_seq_no<>0) THEN RAISE EXCEPTION 'scheduled run history exists'; END IF;
DROP INDEX runs_timer_due;
DROP INDEX agent_runs_active_session;
DROP INDEX agent_runs_active_parent;
CREATE INDEX agent_runs_active_session ON agent_runs(session_id,enqueue_no)
 WHERE status NOT IN ('COMPLETED','FAILED','CANCELED','QUARANTINED_POISON_PILL');
CREATE INDEX agent_runs_active_parent ON agent_runs(parent_session_id,enqueue_no)
 WHERE mode='queued' AND status NOT IN ('COMPLETED','FAILED','CANCELED','QUARANTINED_POISON_PILL');
DROP INDEX sessions_idle_weave;
DROP TRIGGER update_session_activity ON sessions;
DROP FUNCTION lamp_mark_session_activity();
ALTER TABLE sessions DROP COLUMN last_weaved_seq_no,DROP COLUMN last_activity_at,DROP COLUMN weave_retry_at;
ALTER TABLE agent_runs DROP COLUMN origin,DROP COLUMN run_kind;
ALTER TABLE agent_runs DROP CONSTRAINT agent_runs_status_check, ADD CONSTRAINT agent_runs_status_check CHECK (status IN ('QUEUED','RUNNING','WAITING_TIMER','WAITING_REMOTE_JOB','WAITING_APPROVAL','WAITING_USER_INPUT','COMPLETED','FAILED','CANCELED','QUARANTINED_POISON_PILL'));
UPDATE agent_versions v SET tool_policy=jsonb_set(tool_policy,'{allowed_tools}',(v.tool_policy->'allowed_tools') - 'schedule_wakeup' - 'list_wakeups' - 'cancel_wakeup')
 WHERE version=1 AND agent_id='dot-default' AND EXISTS(SELECT FROM agent_definitions d WHERE d.id=v.agent_id AND d.visibility='SYSTEM');
END
$downgrade$;

DO $downgrade$
BEGIN
    LOCK TABLE triggers,trigger_event_buffer,trigger_firings IN ACCESS EXCLUSIVE MODE;
    IF EXISTS(SELECT FROM triggers) THEN
        RAISE EXCEPTION 'cannot remove configured pulse triggers and their receipts'
            USING ERRCODE='55000', HINT='Restore the pre-Phase-13 backup or initialize a fresh database.';
    END IF;
    DROP TABLE trigger_firings,trigger_event_buffer,triggers;
    ALTER TABLE users DROP COLUMN tenant_subject;
END
$downgrade$;

COMMIT;
