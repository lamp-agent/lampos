"""Exercise owner MCP row security as a non-bypass role on disposable PostgreSQL 17."""
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import time


ROOT = Path(__file__).resolve().parents[2]
POLICY = ROOT / "deploy/postgres/rls"
TESTS = {"TestOwnerMCPRowSecurity", "TestMCPHubPostgres", "TestMCPHubActivatesAndRevokesAgentTools"}


def main():
    # Never take a caller's DSN, expose a public port or pass a password in argv.
    env = {k: v for k, v in os.environ.items() if not k.startswith(("LAMP_", "PG", "POSTGRES_"))}
    env["POSTGRES_PASSWORD"] = secrets.token_hex(24)

    def docker(*args, sql=None, check=True):
        return subprocess.run(["docker", *args], input=sql, env=env, check=check,
                              text=True, encoding="utf-8", capture_output=True, timeout=180)

    cid = docker("run", "--rm", "-d", "-e", "POSTGRES_PASSWORD", "-e", "POSTGRES_DB=pilot",
                 "--tmpfs", "/var/lib/postgresql/data", "-p", "127.0.0.1::5432",
                 "pgvector/pgvector:pg17").stdout.strip()
    del env["POSTGRES_PASSWORD"]

    def execute(sql, db="pilot", user="lamp_pilot"):
        result = docker("exec", "-i", cid, "psql", "-XqAt", "-v", "ON_ERROR_STOP=1",
                        "-U", user, "-d", db, sql=sql, check=False)
        if result.returncode:
            raise RuntimeError("Temporary database setup failed" if user == "postgres" else result.stderr[-1000:])
        return result.stdout.strip()

    try:
        address = docker("port", cid, "5432/tcp").stdout.strip()
        if not re.fullmatch(r"127\.0\.0\.1:\d+", address):
            raise RuntimeError("Expected one loopback port")
        for _ in range(90):
            if not docker("exec", cid, "pg_isready", "-q", "-h", "127.0.0.1",
                          "-U", "postgres", "-d", "pilot", check=False).returncode:
                break
            time.sleep(0.5)
        else:
            raise TimeoutError("Temporary PostgreSQL did not start")
        password = secrets.token_hex(24)
        execute(f"""
            CREATE ROLE lamp_pilot LOGIN NOSUPERUSER NOBYPASSRLS NOCREATEROLE NOCREATEDB PASSWORD '{password}';
            CREATE ROLE lamp_reader LOGIN NOSUPERUSER NOBYPASSRLS NOCREATEROLE NOCREATEDB;
            CREATE DATABASE restored;
            GRANT CREATE ON DATABASE pilot,restored TO lamp_pilot;
            CREATE EXTENSION vector;
        """, user="postgres")
        execute("CREATE EXTENSION vector", db="restored", user="postgres")
        dsn = f"postgres://lamp_pilot:{password}@{address}/pilot?sslmode=disable"
        settings = dict(env, LAMP_TEST_OWNER_MCP_RLS_DSN=dsn, LAMP_TEST_POSTGRES_DSN=dsn)
        # The OAuth transport subtest needs a separate Valkey installation.
        # This database-only gate covers normal activation and revocation.
        select = "^(" + "|".join(sorted(TESTS)) + ")$/^(memory|postgres)$"
        result = subprocess.run(["go", "test", "-json", "-race", "-count=1", "-run", select, "./gateway"],
                                cwd=ROOT, env=settings, text=True, capture_output=True, timeout=600)
        events = [json.loads(line) for line in result.stdout.splitlines() if line.startswith("{")]
        passed = {e.get("Test") for e in events if e.get("Action") == "pass"}
        expected = TESTS | {"TestMCPHubActivatesAndRevokesAgentTools/postgres"}
        if result.returncode or not expected <= passed or any(e.get("Action") == "skip" for e in events):
            output = "".join(e.get("Output", "") for e in events) + result.stderr
            raise RuntimeError(f"Missing passing tests {sorted(expected - passed)}\n" + output.replace(password, "[redacted]")[-1800:])
        print("Owner MCP isolation, pool reuse and erasure passed.", flush=True)

        # Restore a pre-policy archive on a separate database in the same disposable instance.
        schema = "SET search_path=legacy,public;\n"
        migrations = sorted((ROOT / "deploy/postgres/migrations").glob("*.up.sql"))
        execute("CREATE SCHEMA legacy;\n" + schema + "\n".join(p.read_text(encoding="utf-8") for p in migrations) + """
            INSERT INTO users(tenant_id,subject) VALUES(sha256('pilot'::bytea),'fixture');
            INSERT INTO owner_mcp_servers(user_id,server_id,endpoint,agent_ids)
                SELECT id,'fetch','','[]' FROM users WHERE subject='fixture';
        """)
        dump = ("exec", cid, "pg_dump", "-U", "lamp_pilot", "-n", "legacy", "-Fc", "-d", "pilot")
        docker(*dump, "-f", "/tmp/legacy.dump")
        docker("exec", cid, "pg_restore", "-U", "lamp_pilot", "-e", "-d", "restored", "/tmp/legacy.dump")
        if execute(schema + "SELECT count(*) FROM owner_mcp_servers", "restored") != "1":
            raise RuntimeError("Missing restored MCP registration")
        for name in ("enable", "verify"):
            execute(schema + (POLICY / f"owner_mcp_{name}.sql").read_text())
        execute("GRANT USAGE ON SCHEMA legacy TO lamp_reader; "
                "GRANT SELECT ON legacy.users, legacy.owner_mcp_servers TO lamp_reader")
        execute(schema + (POLICY / "owner_mcp_verify.sql").read_text(), user="lamp_reader")
        counts = execute(schema + """
            SELECT count(*) FROM owner_mcp_servers;
            BEGIN READ ONLY;
            DO $$ BEGIN
                PERFORM set_config('lamp.mcp_owner_id', id::text, true) FROM users
                    WHERE tenant_id=sha256('pilot'::bytea) AND subject='fixture';
            END $$;
            SELECT count(*) FROM owner_mcp_servers;
            COMMIT;
            SELECT count(*) FROM owner_mcp_servers;
        """, user="lamp_reader")
        if counts.splitlines() != ["0", "1", "0"]:
            raise RuntimeError("Reader role did not enforce the transaction boundary")
        denied = docker(*dump, "-f", "/tmp/filtered.dump", check=False)
        if denied.returncode == 0 or "row-level security" not in denied.stderr:
            raise RuntimeError("Expected an unscoped logical dump to fail under forced RLS")
        execute(schema + (POLICY / "owner_mcp_disable.sql").read_text())
        docker(*dump, "-f", "/tmp/after.dump")
        print("Pre-policy restore and logical backup rollback passed.")
    finally:
        docker("rm", "-f", cid)


if __name__ == "__main__":
    main()
