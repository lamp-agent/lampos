BEGIN;
SET LOCAL lock_timeout = '5s';
DO $$ BEGIN
    IF 'evolution_campaigns'::regclass IS DISTINCT FROM to_regclass(format('%I.evolution_campaigns',current_schema()))
       OR 'lamp_schema_version'::regclass IS DISTINCT FROM to_regclass(format('%I.lamp_schema_version',current_schema())) THEN
        RAISE EXCEPTION 'migration 0045 requires the application schema first on the search path';
    END IF;
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=44 AND min_binary_version=43 FOR UPDATE) THEN
        RAISE EXCEPTION 'migration 0045 requires schema version 44';
    END IF;
END $$;
COMMIT;

-- A retry can reuse an index that finished before a connection loss.
-- lamp:next
CREATE INDEX CONCURRENTLY IF NOT EXISTS evolution_creator_history ON evolution_campaigns
    (user_id,agent_id,created_at DESC,id DESC);

-- lamp:next
BEGIN;
SET LOCAL lock_timeout = '5s';
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=44 AND min_binary_version=43 FOR UPDATE) THEN
        RAISE EXCEPTION 'migration 0045 requires schema version 44';
    END IF;
    IF NOT EXISTS (
        SELECT FROM pg_catalog.pg_index i
        JOIN pg_catalog.pg_class c ON c.oid=i.indexrelid
        JOIN pg_catalog.pg_am m ON m.oid=c.relam AND m.amname='btree'
        WHERE i.indrelid=pg_catalog.to_regclass(format('%I.evolution_campaigns',current_schema()))
          AND i.indexrelid=pg_catalog.to_regclass(format('%I.evolution_creator_history',current_schema()))
          AND NOT i.indisunique AND i.indnkeyatts=4 AND i.indnatts=4
          AND i.indpred IS NULL AND i.indexprs IS NULL AND i.indoption::text='0 0 3 3'
          AND i.indisvalid AND i.indisready AND i.indislive
          AND pg_catalog.pg_get_indexdef(i.indexrelid,1,true)='user_id'
          AND pg_catalog.pg_get_indexdef(i.indexrelid,2,true)='agent_id'
          AND pg_catalog.pg_get_indexdef(i.indexrelid,3,true)='created_at'
          AND pg_catalog.pg_get_indexdef(i.indexrelid,4,true)='id'
    ) THEN
        RAISE EXCEPTION 'invalid or unexpected evolution_creator_history (see docs/UPGRADE_0045.md)';
    END IF;
END $$;

ALTER TABLE lamp_schema_version ALTER COLUMN min_binary_version SET DEFAULT 44;
UPDATE lamp_schema_version SET version=45,min_binary_version=44 WHERE id=1 AND version=44;
COMMIT;
