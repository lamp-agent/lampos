BEGIN;
SET LOCAL lock_timeout = '5s';
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=43 FOR UPDATE) THEN
        RAISE EXCEPTION 'migration 0044 requires schema version 43';
    END IF;
END $$;

-- Keep only the latest complete, owner-scoped observation. Existing trigger
-- deletion and erasure paths remove it with the subscription.
ALTER TABLE triggers
    ADD COLUMN calendar_observation jsonb,
    DROP CONSTRAINT trigger_personal_snapshot,
    ADD CONSTRAINT trigger_personal_snapshot CHECK (snapshot IS NULL OR (
        kind='CRON' AND actor_type='HUMAN' AND actor_id=user_id AND left(tenant_id,4)<>'app.'
        AND jsonb_typeof(snapshot)='object'
        AND snapshot->>'connection_id' ~ '^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$'
        AND ((snapshot->>'kind' IN ('google_calendar_next_24h','gmail_unread_counts')
              AND snapshot - 'kind' - 'connection_id' = '{}'::jsonb)
          OR (snapshot->>'kind'='google_calendar_prep'
              AND snapshot->>'prep_connection_id' ~ '^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$'
              AND snapshot->>'prep_connection_id'<>snapshot->>'connection_id'
              AND snapshot - 'kind' - 'connection_id' - 'prep_connection_id' = '{}'::jsonb))
    ) IS TRUE) NOT VALID;

ALTER TABLE lamp_schema_version ALTER COLUMN min_binary_version SET DEFAULT 43;
UPDATE lamp_schema_version SET version=44,min_binary_version=43 WHERE id=1 AND version=43;
COMMIT;
