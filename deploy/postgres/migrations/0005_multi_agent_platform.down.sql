BEGIN;

-- Never erase a user's blueprint, installation, or the scope of an existing
-- session or memory. Take locks before checking to exclude concurrent writes.
LOCK TABLE sessions, memories, user_agent_bindings, agent_definitions, agent_versions IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM sessions WHERE agent_id<>'dot-default' OR delegation_ceiling IS NOT NULL)
       OR EXISTS (SELECT 1 FROM memories WHERE scope<>'USER_GLOBAL')
       OR EXISTS (SELECT 1 FROM agent_definitions WHERE owner_user_id IS NOT NULL
            OR id NOT IN ('dot-default','deep-researcher','computer-operator') OR latest_version<>1)
       OR EXISTS (SELECT 1 FROM agent_versions WHERE version<>1)
       OR EXISTS (SELECT 1 FROM user_agent_bindings WHERE agent_id<>'dot-default'
            OR NOT enabled OR custom_persona_override<>'') THEN
        RAISE EXCEPTION 'multi-agent data requires schema 0005; downgrade would lose data' USING ERRCODE='23514';
    END IF;
END;
$$;
DROP INDEX memories_agent_cursor;
ALTER TABLE memories DROP COLUMN scope, DROP COLUMN agent_id;
DROP TRIGGER bind_default_agent ON users;
DROP FUNCTION lamp_bind_default_agent();
DROP TABLE user_agent_bindings;
DROP FUNCTION lamp_guard_agent_primary_binding();
DROP TRIGGER sessions_agent_guard ON sessions;
DROP FUNCTION lamp_guard_session_agent();
DROP INDEX uk_agent_primary_session;
CREATE UNIQUE INDEX uk_dots_primary_session ON sessions(dot_id) WHERE kind='PRIMARY_DOT';
ALTER TABLE sessions DROP COLUMN agent_id, DROP COLUMN delegation_ceiling;
ALTER TABLE agent_definitions DROP CONSTRAINT agent_latest_version_fk;
DROP TABLE agent_versions;
DROP TABLE agent_definitions;

COMMIT;
