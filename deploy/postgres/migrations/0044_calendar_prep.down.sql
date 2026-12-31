BEGIN;
SET LOCAL lock_timeout = '5s';
-- Drain writers first. Serialize the guard with any last firing, inbox
-- approval and worker transition. Keep reads of run history available.
LOCK TABLE triggers IN ACCESS EXCLUSIVE MODE;
LOCK TABLE proactive_inbox_items, agent_runs, trigger_event_buffer IN SHARE ROW EXCLUSIVE MODE;
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=44 FOR UPDATE) THEN
        RAISE EXCEPTION 'migration 0044 rollback requires schema version 44';
    END IF;
    IF EXISTS (SELECT FROM triggers WHERE snapshot->>'kind'='google_calendar_prep' AND status<>'CANCELED') THEN
        RAISE EXCEPTION 'cancel calendar preparation subscriptions before rollback';
    END IF;
    IF EXISTS (
        SELECT FROM agent_runs r
        WHERE r.status NOT IN ('COMPLETED','COMPLETED_SUPPRESSED','FAILED','CANCELED','QUARANTINED_POISON_PILL')
          AND (EXISTS (SELECT FROM proactive_inbox_items i
                       WHERE i.action_kind='calendar_prep' AND i.status='APPROVED' AND i.approval_run_id=r.id::text)
            OR EXISTS (SELECT FROM trigger_firings f JOIN triggers t ON t.id=f.trigger_id
                       WHERE f.run_id=r.id AND t.snapshot->>'kind'='google_calendar_prep'))
    ) THEN
        RAISE EXCEPTION 'finish calendar preparation runs before rollback';
    END IF;
    -- A 0043 scheduler would interpret the reserved event as ordinary input.
    IF EXISTS (
        SELECT FROM trigger_event_buffer e LEFT JOIN agent_runs r ON r.id=e.run_id
        WHERE e.external_event_id ~ '^github-ci-failure-v1-[0-9a-f]{64}$'
          AND (e.consumed_at IS NULL OR r.status NOT IN
               ('COMPLETED','COMPLETED_SUPPRESSED','FAILED','CANCELED','QUARANTINED_POISON_PILL'))
    ) THEN
        RAISE EXCEPTION 'drain GitHub workflow alerts before rollback';
    END IF;
END $$;

-- The previous reader only projects expiry from expires_at. Materialize
-- the now-invalid approvals and keep each trigger and receipt for history.
UPDATE proactive_inbox_items SET status='EXPIRED',decided_at=clock_timestamp()
 WHERE action_kind='calendar_prep' AND status='PENDING_APPROVAL';
UPDATE triggers SET snapshot=NULL
 WHERE snapshot->>'kind'='google_calendar_prep' AND status='CANCELED';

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

ALTER TABLE lamp_schema_version ALTER COLUMN min_binary_version SET DEFAULT 42;
UPDATE lamp_schema_version SET version=43,min_binary_version=42 WHERE id=1 AND version=44;
COMMIT;
