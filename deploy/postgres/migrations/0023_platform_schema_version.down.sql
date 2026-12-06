BEGIN;
SET LOCAL lock_timeout = '5s';
DROP TABLE lamp_schema_version;
COMMIT;
