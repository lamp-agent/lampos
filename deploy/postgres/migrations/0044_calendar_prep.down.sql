BEGIN;
SET LOCAL lock_timeout = '5s';
LOCK TABLE triggers IN ACCESS EXCLUSIVE MODE;
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=44 FOR UPDATE) THEN
        RAISE EXCEPTION 'migration 0044 rollback requires schema version 44';
    END IF;
    IF EXISTS (SELECT FROM triggers WHERE snapshot->>'kind'='google_calendar_prep') THEN
        RAISE EXCEPTION 'remove calendar preparation subscriptions before rollback';
    END IF;
END $$;

ALTER TABLE triggers
    DROP COLUMN calendar_observation,
    DROP CONSTRAINT trigger_personal_snapshot,
    ADD CONSTRAINT trigger_personal_snapshot CHECK (snapshot IS NULL OR (
        kind='CRON' AND actor_type='HUMAN' AND actor_id=user_id AND left(tenant_id,4)<>'app.'
        AND jsonb_typeof(snapshot)='object'
        AND snapshot->>'kind' IN ('google_calendar_next_24h','gmail_unread_counts')
        AND snapshot->>'connection_id' ~ '^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$'
        AND snapshot - 'kind' - 'connection_id' = '{}'::jsonb
    ) IS TRUE) NOT VALID;

UPDATE lamp_schema_version SET version=43 WHERE id=1 AND version=44;
COMMIT;
