BEGIN;
SET LOCAL lock_timeout = '5s';
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=33) THEN
        RAISE EXCEPTION 'migration 0034 requires schema version 33';
    END IF;
END $$;

-- An account can be revoked or replaced independently. A stored reference
-- never grants access. Each use must match the current owner and revision.
ALTER TABLE triggers
    ADD COLUMN snapshot jsonb,
    ADD CONSTRAINT trigger_personal_snapshot CHECK (snapshot IS NULL OR (
        kind='CRON' AND actor_type='HUMAN' AND actor_id=user_id AND left(tenant_id,4)<>'app.'
        AND jsonb_typeof(snapshot)='object'
        AND snapshot->>'kind' IN ('google_calendar_next_24h','gmail_unread_counts')
        AND snapshot->>'connection_id' ~ '^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$'
        AND snapshot - 'kind' - 'connection_id' = '{}'::jsonb
    ) IS TRUE) NOT VALID;

UPDATE lamp_schema_version SET version=34 WHERE id=1 AND version=33;
COMMIT;
