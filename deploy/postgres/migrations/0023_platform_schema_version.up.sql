BEGIN;
SET LOCAL lock_timeout = '5s';

-- Only mark an installed canonical schema. These columns and tables belong
-- to different migration generations, including the latest specialist release.
SELECT s.specialist_version,v.delegation_contract,e.seq_no,pr.version,ce.campaign_id
FROM sessions s,agent_versions v,session_events e,platform_agent_releases pr,evolution_canary_enrollments ce LIMIT 0;

CREATE TABLE lamp_schema_version (
 id smallint PRIMARY KEY CHECK (id=1),
 version integer NOT NULL CHECK (version>0)
);
INSERT INTO lamp_schema_version(id,version) VALUES (1,23);
COMMIT;
