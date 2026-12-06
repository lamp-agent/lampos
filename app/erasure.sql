-- App-owned projection contract. Keep the tombstone separate from the view,
-- which is removed with all of its event and snapshot rows.
CREATE TABLE IF NOT EXISTS lamp_app.erased_owners (
    owner_hash text PRIMARY KEY CHECK (owner_hash ~ '^[0-9a-f]{64}$')
);
CREATE INDEX IF NOT EXISTS views_by_owner ON lamp_app.views ((left(scope_key, 64)));

-- Every journal update begins with INSERT ... ON CONFLICT DO NOTHING. The
-- shared lock permits unrelated sessions of one owner to progress in parallel.
-- The check runs as a separate command after acquiring the lock, so it sees
-- the commit of an eraser that held the exclusive lock when this insert began.
CREATE OR REPLACE FUNCTION lamp_app.guard_view_owner() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    owner_hash_key text := left(NEW.scope_key, 64);
BEGIN
    IF NEW.scope_key !~ '^[0-9a-f]{64}:[0-9a-f]{64}$' THEN
        RAISE EXCEPTION 'invalid view scope' USING ERRCODE = '23514';
    END IF;
    PERFORM pg_advisory_xact_lock_shared(hashtextextended(owner_hash_key, 428807022));
    IF EXISTS (SELECT FROM lamp_app.erased_owners WHERE owner_hash=owner_hash_key) THEN
        RAISE EXCEPTION 'view owner erased' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END $$;
CREATE OR REPLACE TRIGGER guard_view_owner BEFORE INSERT ON lamp_app.views
    FOR EACH ROW EXECUTE FUNCTION lamp_app.guard_view_owner();

CREATE OR REPLACE FUNCTION lamp_app.erase_owner(owner_hash_key text) RETURNS boolean
LANGUAGE plpgsql AS $$
BEGIN
    IF owner_hash_key IS NULL OR owner_hash_key !~ '^[0-9a-f]{64}$' THEN
        RAISE EXCEPTION 'invalid owner digest' USING ERRCODE = '23514';
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended(owner_hash_key, 428807022));
    INSERT INTO lamp_app.erased_owners VALUES (owner_hash_key) ON CONFLICT DO NOTHING;
    DELETE FROM lamp_app.views WHERE left(scope_key, 64)=owner_hash_key;
    RETURN NOT EXISTS (SELECT FROM lamp_app.views WHERE left(scope_key, 64)=owner_hash_key);
END $$;
