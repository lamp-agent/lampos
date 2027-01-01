BEGIN;
SET LOCAL lock_timeout = '5s';
DO $$ BEGIN
    IF 'lamp_schema_version'::regclass IS DISTINCT FROM to_regclass(format('%I.lamp_schema_version',current_schema())) THEN
        RAISE EXCEPTION 'migration 0045 rollback requires the application schema first on the search path';
    END IF;
    IF NOT EXISTS (SELECT FROM lamp_schema_version WHERE id=1 AND version=45 FOR UPDATE) THEN
        RAISE EXCEPTION 'migration 0045 rollback requires schema version 45';
    END IF;
    IF NOT EXISTS (
        SELECT FROM pg_catalog.pg_index i
        JOIN pg_catalog.pg_class c ON c.oid=i.indexrelid
        JOIN pg_catalog.pg_am m ON m.oid=c.relam AND m.amname='btree'
        WHERE i.indrelid=pg_catalog.to_regclass(format('%I.evolution_campaigns',current_schema()))
          AND i.indexrelid=pg_catalog.to_regclass(format('%I.evolution_creator_history',current_schema()))
          AND NOT i.indisunique AND i.indnkeyatts=4 AND i.indnatts=4
          AND i.indpred IS NULL AND i.indexprs IS NULL AND i.indoption::text='0 0 3 3'
          AND pg_catalog.pg_get_indexdef(i.indexrelid,1,true)='user_id'
          AND pg_catalog.pg_get_indexdef(i.indexrelid,2,true)='agent_id'
          AND pg_catalog.pg_get_indexdef(i.indexrelid,3,true)='created_at'
          AND pg_catalog.pg_get_indexdef(i.indexrelid,4,true)='id'
    ) THEN
        RAISE EXCEPTION 'missing or unexpected evolution_creator_history';
    END IF;
END $$;

-- Retire the local index and the watermark together, even on lock timeout.
DO $$ BEGIN
    EXECUTE format('DROP INDEX %I.evolution_creator_history',current_schema());
END $$;

ALTER TABLE lamp_schema_version ALTER COLUMN min_binary_version SET DEFAULT 43;
UPDATE lamp_schema_version SET version=44,min_binary_version=43 WHERE id=1 AND version=45;
COMMIT;
