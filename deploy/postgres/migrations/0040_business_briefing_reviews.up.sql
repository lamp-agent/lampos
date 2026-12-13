BEGIN;
SET LOCAL lock_timeout = '5s';
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=39 FOR UPDATE) THEN
        RAISE EXCEPTION 'migration 0040 requires schema version 39';
    END IF;
END $$;

-- Scheduler admits a briefing with its run. Historical runs have no consent
-- snapshot and are never backfilled. A reviewed decision carries no message
-- text, event payload, recipient identity or reviewer-supplied free text.
CREATE TABLE evolution_briefing_reviews (
    run_id uuid PRIMARY KEY REFERENCES agent_runs(id) ON DELETE CASCADE,
    business_app_id text NOT NULL,
    agent_version integer NOT NULL CHECK (agent_version>0),
    campaign_id uuid REFERENCES evolution_campaigns(id) ON DELETE CASCADE,
    actual_decision text CHECK (actual_decision IN ('publish','suppress')),
    expected_decision text CHECK (expected_decision IN ('publish','suppress')),
    reviewed_at timestamptz,
    consumed_at timestamptz,
    CONSTRAINT briefing_review_complete CHECK (
        (actual_decision IS NULL)=(reviewed_at IS NULL)
        AND (expected_decision IS NULL)=(reviewed_at IS NULL)
    ),
    CONSTRAINT briefing_review_consumed_error CHECK (
        consumed_at IS NULL OR (reviewed_at IS NOT NULL AND actual_decision<>expected_decision)
    )
);
CREATE INDEX evolution_briefing_campaign ON evolution_briefing_reviews(campaign_id,agent_version);
CREATE INDEX evolution_briefing_pending ON evolution_briefing_reviews(business_app_id,agent_version,reviewed_at,run_id)
    WHERE actual_decision<>expected_decision AND consumed_at IS NULL;

-- A canceled subscription can consume queued events without firing. Keep
-- both receipt fields nullable and require a complete, scrubbed admission.
ALTER TABLE trigger_event_buffer
    ADD COLUMN run_id uuid REFERENCES agent_runs(id) DEFERRABLE INITIALLY DEFERRED,
    ADD COLUMN batch_size integer,
    ADD CONSTRAINT trigger_buffer_batch CHECK (
        (run_id IS NULL AND batch_size IS NULL)
        OR (run_id IS NOT NULL AND batch_size IS NOT NULL AND batch_size BETWEEN 1 AND 32
            AND consumed_at IS NOT NULL AND payload IS NULL)
    ) NOT VALID;
CREATE INDEX trigger_buffer_run ON trigger_event_buffer(run_id) WHERE run_id IS NOT NULL;

-- Recover only provable 0039 managed admissions. Match the immutable firing,
-- owner and participant, the ordered input members and the cleared receipts.
-- A slot spans a global sequence, so a range alone cannot establish membership.
-- Avoid retaining a deferred trigger queue for the duration of the backfill.
SET CONSTRAINTS trigger_event_buffer_run_id_fkey IMMEDIATE;
WITH managed AS (
    SELECT f.trigger_id,f.run_id,f.slot_key,r.input->'events' AS events
    FROM tenant_apps a
    JOIN triggers t ON t.tenant_id='app.'||a.id AND t.agent_id=a.developer_agent_id
    JOIN sessions s ON s.id=t.session_id AND s.app_id=a.id AND s.agent_id=t.agent_id
    JOIN trigger_firings f ON f.trigger_id=t.id
    JOIN agent_runs r ON r.id=f.run_id AND r.session_id=s.id AND r.dot_id=s.dot_id
    JOIN users u ON u.id=r.user_id AND u.subject=t.user_id AND u.tenant_id=sha256(r.tenant_subject)
    WHERE a.developer_managed AND t.kind='EVENT_STREAM' AND t.actor_type='HUMAN'
      AND r.origin='PROACTIVE_EVENT_BATCH' AND r.traffic_class='LIVE'
      AND r.tenant_subject=convert_to(t.tenant_id,'UTF8')
      AND r.input @> '{"analysis_only":true,"participant":{"actor_type":"HUMAN"}}'
      AND r.input#>>'{participant,actor_id}'=t.actor_id
), members AS (
    SELECT m.run_id,m.slot_key,jsonb_array_length(m.events) AS size,b.seq_no,e.pos,
           count(*) OVER (PARTITION BY b.seq_no) AS claims
    FROM managed m
    CROSS JOIN LATERAL jsonb_array_elements(
        CASE WHEN jsonb_typeof(m.events)='array' THEN m.events END
    ) WITH ORDINALITY AS e(item,pos)
    JOIN trigger_event_buffer b ON b.trigger_id=m.trigger_id
        AND b.external_event_id=e.item->>'external_event_id' AND b.seq_no::text=e.item->>'seq_no'
        AND b.consumed_at IS NOT NULL AND b.payload IS NULL
), complete AS (
    SELECT run_id,size,array_agg(seq_no ORDER BY pos) AS seqs
    FROM members GROUP BY run_id,slot_key,size
    HAVING size BETWEEN 1 AND 32 AND count(*)=size AND bool_and(claims=1)
      AND array_agg(seq_no ORDER BY pos)=array_agg(seq_no ORDER BY seq_no)
      AND slot_key='batch:'||min(seq_no)||':'||max(seq_no)
)
UPDATE trigger_event_buffer b SET run_id=c.run_id,batch_size=c.size
FROM complete c CROSS JOIN LATERAL unnest(c.seqs) AS member(seq_no)
WHERE b.seq_no=member.seq_no;

UPDATE lamp_schema_version SET version=40 WHERE id=1 AND version=39;
COMMIT;
