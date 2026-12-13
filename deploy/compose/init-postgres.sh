#!/bin/sh
# On a new PGDATA the official Postgres image runs this file before opening
# the TCP listener. Down migrations must never appear in the initializer.
(
    set -eu
    export LC_ALL=C
    cd "${LAMP_MIGRATION_DIR:-/lamp-migrations}"
    n=0
    for migration in *.up.sql; do
        n=$((n + 1))
        case "$migration" in
            "$(printf '%04d' "$n")"_*.up.sql) ;;
            *) echo "Missing or unordered migration $n" >&2; exit 1 ;;
        esac
        test -s "${migration%.up.sql}.down.sql"
        psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -f "$migration"
    done
)
