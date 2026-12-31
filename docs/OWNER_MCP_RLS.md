# Row security for personal MCP registrations

This optional PostgreSQL 17 pilot protects `owner_mcp_servers`. It covers personal
server settings, Agent selections and activation generations. Other tables,
including OAuth connections, keep their existing authorization paths. The
pilot changes no roles, grants, migration numbers or API contracts.

## Decide whether to enable it

Gateway and Runtime still authorize each request. The
[registration store](../pkg/plugin/extension/store/mcp.go) keeps the tenant,
subject and erasure predicates on list, register, update and remove. For each
operation it starts a read-committed transaction, resolves the authenticated
owner's internal UUID from `users` and binds it with transaction-local
`set_config`. An absent or erasing user binds an empty value. This adds a
lookup and transaction boundaries even before policy activation. Measure
registration lookup latency and connection wait time under your workload.

The policies protect against an omitted owner predicate in a scoped query.
They require the registered owner and recheck `users.erasing` at statement
time. An unscoped query sees no registrations. A connection that can run
arbitrary SQL can also change a custom setting. Keep database credentials
private, restrict DDL privileges and retain application checks. The service
rejects registration operations when row security is enabled but its database
role bypasses it.

## Rehearse on a disposable database

From the repository root with Docker, Go and the race detector available, run

```sh
python3 deploy/tests/owner_mcp_rls.py
```

The rehearsal starts a private PostgreSQL 17 container on a random loopback
port. It ignores configured database addresses. The container bootstrap
provisions pgvector, an ordinary owner and a separate read-only login.
The owner runs migrations, the policies and the Gateway tests without
superuser, `BYPASSRLS` or role
creation privileges. It uses the same backend connection for different
owners and checks rollback after a rejected write. A separate connection
starts erasure while the first holds an older scope. The test then exercises
the SQL purge and checks physical deletion after removing the policies.
The reader sees one authorized registration only inside its bound transaction.

## Roll out after the mixed-version window

1. Confirm that your backup and restore process covers the whole table.
   Keep the policy off if this remains unverified.
2. Upgrade every process accessing registrations, including combined
   `lampd` deployments. Drain older connections. Older binaries do not bind
   the owner and cannot read or update registrations once the policy is on.
3. Connect directly to the writable primary with the existing non-bypass
   table owner. Set the intended application schema first in `search_path`.
   Make sure `current_schema()` is that schema, `row_security` is on and
   `lamp.mcp_owner_id` has no role, database or session default.
4. In a short maintenance window run the following from the repository root.
   Use local PostgreSQL service definitions for credentials. Replace the
   example service names with your own. The first command takes an exclusive
   table lock and aborts after three seconds of lock contention. It refuses
   a table with existing policies or row security settings.

```sh
psql -X -v ON_ERROR_STOP=1 -d "service=lamp_owner" -f deploy/postgres/rls/owner_mcp_enable.sql
psql -X -v ON_ERROR_STOP=1 -d "service=lamp_gateway" -f deploy/postgres/rls/owner_mcp_verify.sql
psql -X -v ON_ERROR_STOP=1 -d "service=lamp_runtime" -f deploy/postgres/rls/owner_mcp_verify.sql
```

5. Verify every effective service role. In a staging copy, use two personal
   accounts from different tenants with the same user name. Save distinct
   preferences, read `GET /v1/agent-api/mcp/catalog` as each owner and
   remove one installation. Confirm the other survives. Use the production
   pool configuration and repeat after reconnecting.

## Roll back or restore

Before reverting to any older binary, use the same table owner and schema.

```sh
psql -X -v ON_ERROR_STOP=1 -d "service=lamp_owner" -f deploy/postgres/rls/owner_mcp_disable.sql
```

This transaction removes the two pilot policies and restores the previous
row security flags. It refuses an unexpected set of policies. Investigate
drift or lock contention before proceeding. Verify both owners again.

The rehearsal restores a pre-policy logical archive into a fresh database.
Such an archive does not carry the pilot. Apply erasure tombstones and
verify ownership before restoring traffic. Re-enable only after upgrading
all callers. If a restore already includes the policies, run the verification
script before reconnecting services.

Under forced row security, an ordinary unscoped table owner cannot complete
the default `pg_dump` of this table. Allowing a filtered dump can omit all
registrations. Keep a separately tested full backup path or leave the pilot
disabled. Do not grant bypass privileges to an application role for backups.
The rehearsal checks that the ordinary dump fails during enforcement and
works again after rollback.
