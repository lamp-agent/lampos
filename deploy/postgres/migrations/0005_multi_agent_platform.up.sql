BEGIN;

CREATE TABLE agent_definitions (
    id varchar(64) COLLATE "C" PRIMARY KEY,
    owner_user_id uuid REFERENCES users(id),
    visibility text NOT NULL CHECK (visibility IN ('SYSTEM','PUBLIC','PRIVATE')),
    archetype text NOT NULL CHECK (archetype IN ('COMPANION','TASK_SPECIALIST')),
    latest_version integer NOT NULL DEFAULT 1 CHECK (latest_version > 0),
    status text NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE','ARCHIVED')),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CHECK (id ~ '^[a-z][a-z0-9]*(-[a-z0-9]+)*$' AND id !~ '^(aux|con|nul|prn|(com|lpt)[0-9])$'),
    CHECK ((visibility = 'SYSTEM') = (owner_user_id IS NULL))
);
CREATE INDEX agent_definitions_owner ON agent_definitions(owner_user_id, id);
CREATE TABLE agent_versions (
    agent_id varchar(64) COLLATE "C" NOT NULL REFERENCES agent_definitions(id),
    version integer NOT NULL CHECK (version > 0),
    system_prompt text NOT NULL,
    model_role_overrides jsonb NOT NULL CHECK (jsonb_typeof(model_role_overrides) = 'object'),
    harness_defaults jsonb NOT NULL CHECK (jsonb_typeof(harness_defaults) = 'object'),
    tool_policy jsonb NOT NULL CHECK (jsonb_typeof(tool_policy) = 'object'),
    mounted_skills jsonb NOT NULL CHECK (jsonb_typeof(mounted_skills) = 'array'),
    sandbox_policy text NOT NULL CHECK (sandbox_policy IN ('NONE','EPHEMERAL_ONLY','PERSONAL_COMPUTER')),
    memory_policy text NOT NULL CHECK (memory_policy IN ('NONE','AGENT_ONLY','GLOBAL_AND_AGENT')),
    handoff_agent_ids jsonb NOT NULL CHECK (jsonb_typeof(handoff_agent_ids) = 'array'),
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (agent_id),
    UNIQUE (agent_id, version)
);
ALTER TABLE agent_definitions ADD CONSTRAINT agent_latest_version_fk
    FOREIGN KEY (id, latest_version) REFERENCES agent_versions(agent_id, version) DEFERRABLE INITIALLY DEFERRED;
-- Historical sessions belong to Dot. Seed its active blueprint before attaching them.
INSERT INTO agent_definitions (id,visibility,archetype) VALUES ('dot-default','SYSTEM','COMPANION');
INSERT INTO agent_versions
    (agent_id,version,system_prompt,model_role_overrides,harness_defaults,tool_policy,
     mounted_skills,sandbox_policy,memory_policy,handoff_agent_ids)
VALUES ('dot-default',1,'You are Lumi, a personal companion for everyday tasks. Delegate research or workspace tasks to the appropriate specialist.',
    '{}','{"max_recent_turns":10,"max_steps":8,"code_mode_enabled":true,"sync_call_context":true}',
    '{"always_loaded_tools":["search_memory","spawn_subagent"],"allowed_tools":["get_task_status","read_artifact","save_memory","search_memory","search_tools","spawn_subagent","unload_skills","web_fetch","web_search"],"allowed_mcp_servers":[]}',
    '[]','PERSONAL_COMPUTER','GLOBAL_AND_AGENT','["computer-operator","deep-researcher"]');

ALTER TABLE sessions ADD COLUMN agent_id varchar(64) COLLATE "C" NOT NULL DEFAULT 'dot-default',
    ADD COLUMN delegation_ceiling jsonb CHECK (delegation_ceiling IS NULL OR
        (parent_session_id IS NOT NULL AND jsonb_typeof(delegation_ceiling)='object')),
    ADD CONSTRAINT session_agent_fk FOREIGN KEY (agent_id) REFERENCES agent_versions(agent_id);
ALTER TABLE sessions ALTER COLUMN agent_id DROP DEFAULT;
-- dots.user_id is unique, so each (dot_id,agent_id) names one user's companion.
DROP INDEX uk_dots_primary_session;
CREATE UNIQUE INDEX uk_agent_primary_session ON sessions(dot_id,agent_id) WHERE kind='PRIMARY_DOT';
CREATE FUNCTION lamp_guard_session_agent() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        IF ROW(OLD.agent_id,OLD.delegation_ceiling) IS DISTINCT FROM ROW(NEW.agent_id,NEW.delegation_ceiling) THEN
            RAISE EXCEPTION 'session agent and delegation ceiling are immutable' USING ERRCODE = '23514';
        END IF;
    ELSIF NEW.kind = 'PRIMARY_DOT' AND NOT EXISTS (
        SELECT 1 FROM agent_definitions WHERE id=NEW.agent_id AND archetype='COMPANION'
    ) THEN
        RAISE EXCEPTION 'primary session requires a companion agent' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER sessions_agent_guard BEFORE INSERT OR UPDATE OF agent_id,delegation_ceiling ON sessions
    FOR EACH ROW EXECUTE FUNCTION lamp_guard_session_agent();

CREATE TABLE user_agent_bindings (
    user_id uuid NOT NULL REFERENCES users(id),
    agent_id varchar(64) COLLATE "C" NOT NULL REFERENCES agent_definitions(id),
    enabled boolean NOT NULL DEFAULT true,
    custom_persona_override text NOT NULL DEFAULT '',
    primary_session_id uuid REFERENCES sessions(id),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (user_id,agent_id)
);
CREATE FUNCTION lamp_guard_agent_primary_binding() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.primary_session_id IS NOT NULL AND NOT EXISTS (
        SELECT 1 FROM sessions s JOIN dots d ON d.id=s.dot_id
        WHERE s.id=NEW.primary_session_id AND d.user_id=NEW.user_id
          AND s.kind='PRIMARY_DOT' AND s.agent_id=NEW.agent_id
    ) THEN
        RAISE EXCEPTION 'primary session does not match agent and owner' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER agent_primary_binding_guard BEFORE INSERT OR UPDATE OF user_id,agent_id,primary_session_id
    ON user_agent_bindings FOR EACH ROW EXECUTE FUNCTION lamp_guard_agent_primary_binding();
CREATE FUNCTION lamp_bind_default_agent() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO user_agent_bindings (user_id,agent_id) VALUES (NEW.id,'dot-default');
    RETURN NEW;
END;
$$;
CREATE TRIGGER bind_default_agent AFTER INSERT ON users FOR EACH ROW EXECUTE FUNCTION lamp_bind_default_agent();
INSERT INTO user_agent_bindings (user_id,agent_id,primary_session_id)
SELECT u.id,'dot-default',s.id FROM users u LEFT JOIN dots d ON d.user_id=u.id
    LEFT JOIN sessions s ON s.dot_id=d.id AND s.kind='PRIMARY_DOT';

ALTER TABLE memories ADD COLUMN scope text NOT NULL DEFAULT 'USER_GLOBAL',
    ADD COLUMN agent_id varchar(64) COLLATE "C" REFERENCES agent_definitions(id),
    ADD CONSTRAINT memory_agent_scope CHECK ((scope='USER_GLOBAL' AND agent_id IS NULL)
                                         OR (scope='AGENT_SCOPED' AND agent_id IS NOT NULL));
CREATE INDEX memories_agent_cursor ON memories(dot_id,agent_id,id);

COMMIT;
