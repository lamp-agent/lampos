"""Rehearse upgrades through 0045 and rolling binary compatibility on disposable PostgreSQL 17."""
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import time


ROOT = Path(__file__).resolve().parents[2]
TESTS = {
    "TestUpgrade0030To0034",
    "TestUpgrade0034ToCurrent",
    "TestReleaseMigrationRollbackGuards",
    "TestUpgrade0038EventCases",
    "TestUpgrade0039BriefingReviews",
    "TestUpgrade0039ManagedEventReceipts",
    "TestUpgrade0040BriefingContentVerdicts",
    "TestUpgrade0041FencesInboxAndEvidence",
    "TestUpgrade0042BusinessCanaryDrain",
    "TestUpgrade0043CalendarPreparation",
    "TestUpgrade0044EvolutionHistory",
    "TestPostgresSchemaCompatibility",
    "TestMemoryForgetMigrationProtectsLegacyRows",
}


def main():
    # Do not accept a caller-supplied database, mount the checkout in Docker,
    # publish on a public interface, or put the temporary password in argv.
    env = {k: v for k, v in os.environ.items() if not k.startswith(("LAMP_", "PG"))}
    env["POSTGRES_PASSWORD"] = secrets.token_hex(24)

    def docker(*args):
        return subprocess.check_output(["docker", *args], text=True, env=env, timeout=180).strip()

    cid = docker("run", "--rm", "-d", "-e", "POSTGRES_PASSWORD", "-e", "POSTGRES_DB=upgrade",
                 "--tmpfs", "/var/lib/postgresql/data", "-p", "127.0.0.1::5432",
                 "pgvector/pgvector:pg17")
    try:
        address = docker("port", cid, "5432/tcp")
        if not re.fullmatch(r"127\.0\.0\.1:\d+", address):
            raise RuntimeError("Expected a single loopback PostgreSQL port")
        for _ in range(60):
            if subprocess.run(["docker", "exec", cid, "pg_isready", "-q", "-h", "127.0.0.1",
                               "-U", "postgres", "-d", "upgrade"], env=env, timeout=10).returncode == 0:
                break
            time.sleep(0.5)
        else:
            raise TimeoutError("Temporary PostgreSQL instance did not start")
        docker("exec", cid, "psql", "-X", "-v", "ON_ERROR_STOP=1", "-U", "postgres",
               "-d", "upgrade", "-c", "CREATE EXTENSION vector")
        password = env.pop("POSTGRES_PASSWORD")
        settings = dict(env, LAMP_TEST_POSTGRES_DSN=f"postgres://postgres:{password}@{address}/upgrade?sslmode=disable")
        # A skipped or renamed test must not pass a release gate.
        result = subprocess.run(
            ["go", "test", "-json", "-count=1", "-p", "3", "./gateway", "./pkg/lifecycle",
             "-run", "^(" + "|".join(sorted(TESTS)) + ")$"],
            env=settings, cwd=ROOT, stdout=subprocess.PIPE, text=True, timeout=600,
        )
        passed = set()
        for line in result.stdout.splitlines():
            event = json.loads(line)
            if event["Action"] == "pass" and event.get("Test") in TESTS:
                passed.add(event["Test"])
            if event.get("Output"):
                print(event["Output"], end="")
        result.check_returncode()
        if passed != TESTS:
            raise RuntimeError(f"Missing successful upgrade tests: {sorted(TESTS - passed)}")
    finally:
        docker("rm", "-f", cid)


if __name__ == "__main__":
    main()
