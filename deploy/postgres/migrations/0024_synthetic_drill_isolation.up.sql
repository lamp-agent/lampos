BEGIN;
SET LOCAL lock_timeout = '5s';

-- The tenant (personal or app-owned) and subject must both be synthetic.
CREATE FUNCTION lamp_drill_namespace(tenant text, subject text) RETURNS text
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE ns text := regexp_replace(coalesce(tenant,''), '^app[.]', '');
BEGIN
 IF lower(regexp_replace(ns, '^[[:space:]]+', '')) ~ '^(app[.])?(drill_|__drill_|__chaos_)' OR lower(btrim(coalesce(tenant,''))) ~ '^(app[.])?(drill_|__drill_|__chaos_)' OR lower(btrim(subject)) ~ '^(app[.])?(drill_|__drill_|__chaos_)' THEN
  IF ns !~ '^drill_[a-z0-9][a-z0-9_-]{0,57}$' OR subject !~ '^drill_[a-z0-9][a-z0-9_-]{0,57}$' THEN
   RAISE EXCEPTION 'invalid drill namespace' USING ERRCODE='23514';
  END IF;
  RETURN ns;
 END IF;
 RETURN '';
END $$;

-- Refuse previously unclassified reserved identities before installing LIVE defaults.
DO $$ BEGIN
 IF EXISTS(SELECT FROM users WHERE lamp_drill_namespace(convert_from(tenant_subject,'UTF8'),subject)<>'') THEN
  RAISE EXCEPTION 'remove preexisting synthetic data before installing drill isolation';
 END IF;
END $$;

CREATE TABLE drill_compartments (
 drill_id text COLLATE "C" PRIMARY KEY CHECK (drill_id ~ '^drill_[a-z0-9][a-z0-9_-]{0,57}$'),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 retired boolean NOT NULL DEFAULT false
);
CREATE INDEX drill_retention_due ON drill_compartments(created_at,drill_id) WHERE NOT retired;
CREATE FUNCTION lamp_guard_drill_retirement() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP='DELETE' OR NEW.drill_id<>OLD.drill_id OR NEW.created_at<>OLD.created_at OR (OLD.retired AND NOT NEW.retired) THEN
  RAISE EXCEPTION 'immutable drill lifetime' USING ERRCODE='23514';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER drill_retirement BEFORE UPDATE OR DELETE ON drill_compartments FOR EACH ROW EXECUTE FUNCTION lamp_guard_drill_retirement();
ALTER TABLE tenant_apps DROP CONSTRAINT tenant_apps_id_check,
 ADD CONSTRAINT tenant_apps_id_check CHECK (id ~ '^[a-z][a-z0-9-]{0,63}$' OR id ~ '^drill_[a-z0-9][a-z0-9_-]{0,57}$');
ALTER TABLE users ADD COLUMN traffic_class text NOT NULL DEFAULT 'LIVE', ADD COLUMN drill_id text NOT NULL DEFAULT '',
 ADD CONSTRAINT users_drill_class CHECK ((traffic_class='LIVE' AND drill_id='') OR (traffic_class='DRILL_SHADOW' AND drill_id ~ '^drill_[a-z0-9][a-z0-9_-]{0,57}$'));
ALTER TABLE tenant_apps ADD COLUMN traffic_class text NOT NULL DEFAULT 'LIVE', ADD COLUMN drill_id text NOT NULL DEFAULT '',
 ADD CONSTRAINT tenant_apps_drill_class CHECK ((traffic_class='LIVE' AND drill_id='') OR (traffic_class='DRILL_SHADOW' AND drill_id ~ '^drill_[a-z0-9][a-z0-9_-]{0,57}$'));
ALTER TABLE sessions ADD COLUMN traffic_class text NOT NULL DEFAULT 'LIVE', ADD COLUMN drill_id text NOT NULL DEFAULT '',
 ADD CONSTRAINT sessions_drill_class CHECK ((traffic_class='LIVE' AND drill_id='') OR (traffic_class='DRILL_SHADOW' AND drill_id ~ '^drill_[a-z0-9][a-z0-9_-]{0,57}$'));
ALTER TABLE agent_runs ADD COLUMN traffic_class text NOT NULL DEFAULT 'LIVE', ADD COLUMN drill_id text NOT NULL DEFAULT '',
 ADD CONSTRAINT agent_runs_drill_class CHECK ((traffic_class='LIVE' AND drill_id='') OR (traffic_class='DRILL_SHADOW' AND drill_id ~ '^drill_[a-z0-9][a-z0-9_-]{0,57}$'));
-- Delivery attempts fence stale acknowledgements. A claim parked before I/O
-- consumes no callback retry budget, even when it crosses a DEFCON transition.
ALTER TABLE outbox_events ADD COLUMN deferred_attempts integer NOT NULL DEFAULT 0 CHECK (deferred_attempts BETWEEN 0 AND attempts);
ALTER TABLE outbox_events ADD COLUMN traffic_class text NOT NULL DEFAULT 'LIVE', ADD COLUMN drill_id text NOT NULL DEFAULT '',
 ADD CONSTRAINT outbox_events_drill_class CHECK ((traffic_class='LIVE' AND drill_id='') OR (traffic_class='DRILL_SHADOW' AND drill_id ~ '^drill_[a-z0-9][a-z0-9_-]{0,57}$'));
ALTER TABLE users ADD COLUMN is_synthetic boolean GENERATED ALWAYS AS (traffic_class='DRILL_SHADOW') STORED;
ALTER TABLE tenant_apps ADD COLUMN is_synthetic boolean GENERATED ALWAYS AS (traffic_class='DRILL_SHADOW') STORED;

CREATE INDEX drill_owners_pending_erasure ON users(drill_id,id) WHERE traffic_class='DRILL_SHADOW' AND NOT erasing;
CREATE INDEX drill_apps_pending_erasure ON tenant_apps(drill_id) WHERE traffic_class='DRILL_SHADOW';
CREATE FUNCTION lamp_stamp_compartment() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE ns text; app_ns text; principal record; current_class text;
BEGIN
 IF TG_OP='UPDATE' AND (NEW.traffic_class,NEW.drill_id) IS DISTINCT FROM (OLD.traffic_class,OLD.drill_id) THEN
  RAISE EXCEPTION 'immutable traffic provenance' USING ERRCODE='23514';
 END IF;
 CASE TG_TABLE_NAME
 WHEN 'users' THEN
  ns := lamp_drill_namespace(convert_from(NEW.tenant_subject,'UTF8'),NEW.subject);
  IF TG_OP='UPDATE' AND (OLD.tenant_id,OLD.subject) IS DISTINCT FROM (NEW.tenant_id,NEW.subject) THEN
   RAISE EXCEPTION 'immutable owner identity' USING ERRCODE='23514';
  END IF;
 WHEN 'tenant_apps' THEN
  ns := lamp_drill_namespace(NEW.id,NEW.id);
 WHEN 'sessions' THEN
  SELECT u.drill_id,u.tenant_subject INTO STRICT principal FROM dots d JOIN users u ON u.id=d.user_id WHERE d.id=NEW.dot_id;
  ns := principal.drill_id;
  IF TG_OP='UPDATE' AND OLD.dot_id<>NEW.dot_id THEN RAISE EXCEPTION 'immutable session owner' USING ERRCODE='23514'; END IF;
  IF NEW.app_id IS NOT NULL THEN
   SELECT a.drill_id INTO STRICT app_ns FROM tenant_apps a WHERE a.id=NEW.app_id;
   IF app_ns <> ns OR (ns<>'' AND principal.tenant_subject IS DISTINCT FROM convert_to('app.'||NEW.app_id,'UTF8')) THEN RAISE EXCEPTION 'foreign application compartment' USING ERRCODE='23514'; END IF;
  END IF;
 WHEN 'agent_runs' THEN
  IF TG_OP='UPDATE' AND (NEW.user_id,NEW.session_id,NEW.dot_id,NEW.tenant_subject) IS DISTINCT FROM
                        (OLD.user_id,OLD.session_id,OLD.dot_id,OLD.tenant_subject) THEN
   RAISE EXCEPTION 'immutable run owner' USING ERRCODE='23514';
  END IF;
  SELECT s.drill_id INTO STRICT ns FROM sessions s WHERE s.id=NEW.session_id;
  SELECT u.drill_id,u.tenant_subject,u.subject INTO STRICT principal FROM users u WHERE u.id=NEW.user_id;
  IF principal.drill_id <> ns OR lamp_drill_namespace(convert_from(NEW.tenant_subject,'UTF8'),principal.subject) <> ns
      OR (ns<>'' AND principal.tenant_subject IS DISTINCT FROM NEW.tenant_subject) THEN
   RAISE EXCEPTION 'foreign run compartment' USING ERRCODE='23514';
  END IF;
 WHEN 'outbox_events' THEN
  IF TG_OP='UPDATE' AND (NEW.session_id,NEW.run_id,NEW.app_id) IS DISTINCT FROM (OLD.session_id,OLD.run_id,OLD.app_id) THEN
   RAISE EXCEPTION 'immutable callback owner' USING ERRCODE='23514';
  END IF;
  SELECT r.drill_id,s.app_id INTO STRICT principal FROM agent_runs r JOIN sessions s ON s.id=r.session_id
   WHERE r.id=NEW.run_id AND r.session_id=NEW.session_id;
  ns := principal.drill_id;
  IF NEW.app_id IS NOT NULL THEN
   SELECT a.drill_id INTO STRICT app_ns FROM tenant_apps a WHERE a.id=NEW.app_id;
   IF app_ns <> ns OR (ns<>'' AND principal.app_id IS DISTINCT FROM NEW.app_id) THEN RAISE EXCEPTION 'foreign callback compartment' USING ERRCODE='23514'; END IF;
  END IF;
  IF ns<>'' AND NEW.endpoint<>'' THEN RAISE EXCEPTION 'shadow callback cannot address an endpoint' USING ERRCODE='23514'; END IF;
 END CASE;
 current_class := CASE WHEN ns='' THEN 'LIVE' ELSE 'DRILL_SHADOW' END;
 IF (TG_OP='UPDATE' AND (OLD.drill_id<>ns OR OLD.traffic_class<>current_class))
   OR (NEW.drill_id<>'' AND NEW.drill_id<>ns)
   OR (NEW.traffic_class<>'LIVE' AND NEW.traffic_class<>current_class) THEN
  RAISE EXCEPTION 'invalid traffic provenance' USING ERRCODE='23514';
 END IF;
 IF ns<>'' AND TG_TABLE_NAME IN ('users','tenant_apps') AND TG_OP='INSERT' THEN
  INSERT INTO drill_compartments(drill_id) VALUES(ns) ON CONFLICT DO NOTHING;
  PERFORM 1 FROM drill_compartments WHERE drill_id=ns AND NOT retired FOR SHARE;
  IF NOT FOUND THEN RAISE EXCEPTION 'retired drill compartment' USING ERRCODE='23514'; END IF;
 END IF;
 NEW.drill_id:=ns;
 NEW.traffic_class:=current_class;
 RETURN NEW;
END $$;
-- Cost roll-ups and swarm completions follow these edges across sessions.
-- A forged child must never introduce a causal edge to another compartment.
CREATE FUNCTION lamp_guard_drill_run_edge() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE parent_id uuid;
BEGIN
 IF TG_TABLE_NAME='swarm_members' THEN
  SELECT parent_run_id INTO STRICT parent_id FROM swarm_groups WHERE id=NEW.swarm_group_id;
 ELSE
  parent_id := NEW.parent_run_id;
 END IF;
 IF EXISTS(SELECT FROM agent_runs p JOIN agent_runs c ON c.id=NEW.child_run_id WHERE p.id=parent_id
    AND (p.traffic_class='DRILL_SHADOW' OR c.traffic_class='DRILL_SHADOW')
    AND p.user_id<>c.user_id) THEN
  RAISE EXCEPTION 'foreign drill run edge' USING ERRCODE='23514';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER immutable_drill_run_edge BEFORE INSERT OR UPDATE OF parent_run_id,child_run_id ON agent_run_edges FOR EACH ROW EXECUTE FUNCTION lamp_guard_drill_run_edge();
CREATE TRIGGER immutable_drill_swarm_edge BEFORE INSERT OR UPDATE OF swarm_group_id,child_run_id ON swarm_members FOR EACH ROW EXECUTE FUNCTION lamp_guard_drill_run_edge();
CREATE FUNCTION lamp_guard_dot_owner() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.user_id<>OLD.user_id THEN RAISE EXCEPTION 'immutable Dot owner' USING ERRCODE='23514'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER immutable_dot_owner BEFORE UPDATE OF user_id ON dots FOR EACH ROW EXECUTE FUNCTION lamp_guard_dot_owner();
CREATE TRIGGER stamp_drill_compartment BEFORE INSERT OR UPDATE OF traffic_class,drill_id,tenant_subject,tenant_id,subject ON users FOR EACH ROW EXECUTE FUNCTION lamp_stamp_compartment();
CREATE TRIGGER stamp_drill_compartment BEFORE INSERT OR UPDATE OF traffic_class,drill_id,id ON tenant_apps FOR EACH ROW EXECUTE FUNCTION lamp_stamp_compartment();
CREATE TRIGGER stamp_drill_compartment BEFORE INSERT OR UPDATE OF traffic_class,drill_id,dot_id,app_id ON sessions FOR EACH ROW EXECUTE FUNCTION lamp_stamp_compartment();
CREATE TRIGGER stamp_drill_compartment BEFORE INSERT OR UPDATE OF traffic_class,drill_id,user_id,session_id,tenant_subject ON agent_runs FOR EACH ROW EXECUTE FUNCTION lamp_stamp_compartment();
CREATE TRIGGER stamp_drill_compartment BEFORE INSERT OR UPDATE OF traffic_class,drill_id,run_id,session_id,app_id,endpoint ON outbox_events FOR EACH ROW EXECUTE FUNCTION lamp_stamp_compartment();

CREATE TABLE drill_intercepted_calls (
 drill_id text NOT NULL REFERENCES drill_compartments,
 tenant_id text NOT NULL, user_id text NOT NULL,
 session_id uuid NOT NULL REFERENCES sessions ON DELETE CASCADE, run_id text NOT NULL DEFAULT '',
 operation_id text NOT NULL CHECK (length(operation_id) BETWEEN 1 AND 512), tool_name text NOT NULL,
 args jsonb NOT NULL, result jsonb NOT NULL, recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(drill_id,tenant_id,user_id,session_id,run_id,operation_id)
);
CREATE TABLE drill_webhook_receipts (
 event_id uuid PRIMARY KEY REFERENCES outbox_events ON DELETE CASCADE,
 drill_id text NOT NULL REFERENCES drill_compartments,
 event_type text NOT NULL, payload jsonb NOT NULL, recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE FUNCTION lamp_guard_drill_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP='UPDATE' THEN
  IF NEW IS DISTINCT FROM OLD THEN RAISE EXCEPTION 'immutable drill receipt' USING ERRCODE='23514'; END IF;
  RETURN NEW;
 END IF;
 IF TG_TABLE_NAME='drill_intercepted_calls' THEN
  IF NOT EXISTS(SELECT FROM sessions s JOIN dots d ON d.id=s.dot_id JOIN users u ON u.id=d.user_id
   WHERE s.id=NEW.session_id AND s.traffic_class='DRILL_SHADOW' AND s.drill_id=NEW.drill_id
    AND u.subject=NEW.user_id AND u.tenant_subject=convert_to(NEW.tenant_id,'UTF8')
    AND (NEW.run_id='' OR EXISTS(SELECT FROM agent_runs r WHERE r.id=nullif(NEW.run_id,'')::uuid AND r.session_id=s.id AND r.drill_id=s.drill_id))) THEN
   RAISE EXCEPTION 'foreign drill invocation' USING ERRCODE='23514';
  END IF;
 ELSIF NOT EXISTS(SELECT FROM outbox_events e WHERE e.event_id=NEW.event_id AND e.traffic_class='DRILL_SHADOW'
   AND e.drill_id=NEW.drill_id AND e.event_type=NEW.event_type AND e.payload=NEW.payload) THEN
  RAISE EXCEPTION 'foreign drill callback' USING ERRCODE='23514';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER drill_call_owner BEFORE INSERT OR UPDATE ON drill_intercepted_calls FOR EACH ROW EXECUTE FUNCTION lamp_guard_drill_receipt();
CREATE TRIGGER drill_callback_owner BEFORE INSERT OR UPDATE ON drill_webhook_receipts FOR EACH ROW EXECUTE FUNCTION lamp_guard_drill_receipt();

-- Prevent drill observations from entering mining or its source inbox.
CREATE FUNCTION lamp_only_live_evolution_run() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF EXISTS(SELECT FROM users WHERE id=NEW.user_id AND traffic_class='DRILL_SHADOW')
 OR EXISTS(SELECT FROM sessions WHERE id=NEW.session_id AND traffic_class='DRILL_SHADOW')
 OR EXISTS(SELECT FROM agent_runs WHERE id=NEW.run_id AND traffic_class='DRILL_SHADOW') THEN RETURN NULL; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER live_evolution_source BEFORE INSERT OR UPDATE OF run_id,session_id,user_id ON evolution_observation_inbox FOR EACH ROW EXECUTE FUNCTION lamp_only_live_evolution_run();
CREATE FUNCTION lamp_expire_swarms(batch_limit integer,traffic text,owner_tenant text,owner_user text)
RETURNS integer LANGUAGE plpgsql AS $$
DECLARE pending record; wakes integer:=0;
BEGIN
 FOR pending IN SELECT g.id FROM swarm_groups g JOIN agent_runs r ON r.id=g.parent_run_id JOIN users u ON u.id=r.user_id
  WHERE g.status='RUNNING' AND g.timeout_at<=clock_timestamp() AND r.traffic_class=traffic
   AND ((traffic='LIVE' AND owner_tenant='') OR (r.tenant_subject=convert_to(owner_tenant,'UTF8') AND u.subject=owner_user))
  ORDER BY g.timeout_at,g.id LIMIT greatest(0,least(batch_limit,256)) FOR UPDATE OF g SKIP LOCKED
 LOOP IF lamp_resolve_swarm(pending.id) THEN wakes:=wakes+1; END IF; END LOOP;
 RETURN wakes;
END $$;
CREATE OR REPLACE FUNCTION lamp_expire_swarms(batch_limit integer) RETURNS integer LANGUAGE sql AS $$
 SELECT lamp_expire_swarms(batch_limit,'LIVE','','')
$$;
CREATE FUNCTION lamp_guard_evolution_owner() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF EXISTS(SELECT FROM users WHERE id=NEW.user_id AND traffic_class='DRILL_SHADOW') THEN
  RAISE EXCEPTION 'drill owner cannot start a production evolution campaign' USING ERRCODE='23514';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER live_campaign_owner BEFORE INSERT OR UPDATE OF user_id ON evolution_campaigns FOR EACH ROW EXECUTE FUNCTION lamp_guard_evolution_owner();
CREATE TRIGGER live_evolution_source BEFORE INSERT OR UPDATE OF run_id,session_id,user_id ON friction_signals FOR EACH ROW EXECUTE FUNCTION lamp_only_live_evolution_run();
CREATE TRIGGER live_evolution_source BEFORE INSERT OR UPDATE OF run_id,session_id,user_id ON evolution_run_outcomes FOR EACH ROW EXECUTE FUNCTION lamp_only_live_evolution_run();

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
    IF NEW.traffic_class='DRILL_SHADOW' THEN
        SELECT s.app_id,s.external_session_key,s.agent_id,s.dot_id,s.parent_session_id,s.spawned_from_event_id,
               ''::text AS webhook_url,COALESCE(src.bot_hop_count,0)+1 AS next_hop
          INTO target FROM sessions s
          LEFT JOIN session_events src ON src.session_id=s.id AND src.seq_no=NEW.origin_event_seq
          WHERE s.id=NEW.session_id AND s.app_id IS NOT NULL AND s.traffic_class='DRILL_SHADOW' AND s.drill_id=NEW.drill_id;
    ELSE
        SELECT s.app_id,s.external_session_key,s.agent_id,s.dot_id,s.parent_session_id,s.spawned_from_event_id,a.webhook_url,COALESCE(src.bot_hop_count,0)+1 AS next_hop
          INTO target FROM sessions s JOIN tenant_apps a ON a.id=s.app_id
          LEFT JOIN session_events src ON src.session_id=s.id AND src.seq_no=NEW.origin_event_seq
          WHERE s.id=NEW.session_id AND a.status='ACTIVE' AND a.webhook_url<>'';
    END IF;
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

UPDATE lamp_schema_version SET version=24 WHERE id=1 AND version=23;
COMMIT;
