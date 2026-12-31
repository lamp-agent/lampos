BEGIN;
SET LOCAL lock_timeout = '5s';
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=44 FOR UPDATE) THEN
        RAISE EXCEPTION 'migration 0045 requires schema version 44';
    END IF;
END $$;

CREATE INDEX evolution_creator_history ON evolution_campaigns
    (user_id,agent_id,created_at DESC,id DESC);

ALTER TABLE lamp_schema_version ALTER COLUMN min_binary_version SET DEFAULT 44;
UPDATE lamp_schema_version SET version=45,min_binary_version=44 WHERE id=1 AND version=44;
COMMIT;
