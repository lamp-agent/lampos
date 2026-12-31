#!/usr/bin/env python3
"""Restore a synthetic LampOS backup into a fresh, offline PostgreSQL 17 primary."""

import argparse
import contextlib
import json
import os
from pathlib import Path
import secrets
import signal
import subprocess
import sys
import tempfile
import time
import urllib.parse
from unittest.mock import patch

from golden_services import ROOT, docker, services
from phase4_recovery import check, free_ports
from postgres_restore_api import Cell
from runtime_capacity import ensure_local


def emit(stage, **data):
    print(json.dumps({"protocol": "lamp-postgres-restore-v1", "stage": stage, **data},
                     separators=(",", ":"), sort_keys=True, allow_nan=False), flush=True)


def elapsed(start):
    return round((time.monotonic() - start) * 1000)


class Primary:
    def __init__(self, bindings, db="lamp_test"):
        self.container = bindings["LAMP_TEST_PG_CONTAINER"]
        self.db = db
        url = urllib.parse.urlsplit(bindings["LAMP_TEST_POSTGRES_DSN"])
        check(url.hostname == "127.0.0.1", "expected private loopback binding")
        self.dsn = url._replace(path="/" + db).geturl()

    def sql(self, query):
        return docker("exec", "-i", self.container, "psql", "-XqAt", "-v", "ON_ERROR_STOP=1",
                      "-U", "lamp_test", "-d", self.db, input_text=query, timeout=20)

    def archive(self, utility, *args, data=None):
        cmd = ["docker", "exec", "-i", self.container, utility, "-U", "lamp_test", "-d", self.db,
               "--no-owner", "--no-privileges", *args]
        return subprocess.run(cmd, input=data or b"", capture_output=True, check=True, timeout=120).stdout

    def inspect(self):
        state = json.loads(self.sql("""
            SELECT json_build_object('version',current_setting('server_version_num')::int,
                'vector',(SELECT extversion FROM pg_extension WHERE extname='vector'),
                'system_id',system_identifier::text,'writable',NOT pg_is_in_recovery())
            FROM pg_control_system()
        """))
        check(state["writable"] and state["version"] // 10000 == 17 and state["vector"],
              "expected a PostgreSQL 17 primary with pgvector")
        return state

    def snapshot(self, expected_sessions, expected_events):
        # This fixture has linear, unbranched sessions, each with one or two completed turns.
        data = json.loads(self.sql("""
            WITH heads AS (
                SELECT s.*,e.n,e.last FROM sessions s LEFT JOIN LATERAL (
                    SELECT count(*) n, max(seq_no) last FROM session_events WHERE session_id=s.id
                ) e ON true
            )
            SELECT json_build_object(
                'sessions',(SELECT count(*) FROM sessions WHERE last_seq_no>0),
                'events',(SELECT count(*) FROM session_events),
                'runs',(SELECT count(*) FROM agent_runs),
                'views',(SELECT count(*) FROM lamp_app.views),
                'view_events',(SELECT count(*) FROM lamp_app.events),
                'jobs',(SELECT count(*) FROM erasure_jobs),
                'bff_tombstones',(SELECT count(*) FROM lamp_app.erased_owners),
                'consistent',NOT EXISTS (SELECT FROM heads WHERE last_seq_no<>n OR
                    active_head_seq_no<>coalesce(last,0)),
                'unfinished',(SELECT count(*) FROM agent_runs WHERE status<>'COMPLETED' OR lease_owner IS NOT NULL),
                'triggers',(SELECT count(*) FROM triggers),
                'outbox',(SELECT count(*) FROM outbox_events),
                'digest',encode(sha256(convert_to(jsonb_build_array(
                    (SELECT jsonb_agg(s ORDER BY id) FROM sessions s),
                    (SELECT jsonb_agg(e ORDER BY id) FROM session_events e),
                    (SELECT jsonb_agg(r ORDER BY id) FROM agent_runs r),
                    (SELECT jsonb_agg(v ORDER BY scope_key) FROM lamp_app.views v),
                    (SELECT jsonb_agg(e ORDER BY scope_key,seq) FROM lamp_app.events e),
                    (SELECT jsonb_agg(s ORDER BY scope_key,end_seq) FROM lamp_app.snapshots s)
                )::text,'UTF8')),'hex'))
        """))
        if not (data["consistent"] and data["unfinished"] == data["triggers"] == data["outbox"] == 0 and
                data["sessions"] == expected_sessions and data["views"] == 2 * expected_sessions and
                data["events"] == data["runs"] * 2 == expected_events and data["view_events"] > 0):
            emit("inconsistent", **{k: v for k, v in data.items() if k != "digest"})
            raise AssertionError("inconsistent sessions, runs or BFF projections")
        return data

    def wait_for_receipt(self, stage):
        start = time.monotonic()
        previous = -1
        while elapsed(start) < 480000:
            job = json.loads(self.sql("""
                SELECT json_build_object('job',id,'step',step,'attempts',attempts,
                    'seconds',ceil(extract(epoch FROM available_at-clock_timestamp())),
                    'digest',encode(owner_hash,'hex'),'receipt',receipt,
                    'completed',extract(epoch FROM completed_at)::bigint,
                    'redacted',tenant_id IS NULL AND subject IS NULL)
                FROM erasure_jobs
            """))
            check(job["step"] >= previous and job["attempts"] < 4, "erasure failed to advance")
            if previous != job["step"]:
                previous = job["step"]
                emit(stage, step=previous, elapsed_ms=elapsed(start))
            if job["step"] == 5:
                check(job["redacted"] and job["receipt"] and job["completed"], "missing signed evidence")
                return {k: job[k] for k in ("job", "digest", "receipt", "completed")}
            time.sleep(max(1, min(job["seconds"], 30)))
        raise TimeoutError("scheduler erasure deadline")


def restore(source, bindings, archive, snapshot):
    started = time.monotonic()
    target = Primary(bindings, "lamp_restore_" + secrets.token_hex(12))
    check(source.container != target.container, "expected distinct containers")
    Primary(bindings).sql(f"CREATE DATABASE {target.db} TEMPLATE template0")
    target.archive("pg_restore", "--exit-on-error", "--single-transaction", data=archive)
    restore_ms = elapsed(started)
    source_info, target_info = source.inspect(), target.inspect()
    check(source_info["system_id"] != target_info["system_id"], "expected distinct PostgreSQL systems")
    restored = target.snapshot(6, 12)
    check(restored == snapshot and restored["jobs"] == restored["bff_tombstones"] == 0,
          "restored rows differ from the pre-erasure backup")
    emit("restored_offline", restore_ms=restore_ms, postgres=target_info["version"], vector=target_info["vector"],
         distinct_primary=True, matched_snapshot=True, **{k: v for k, v in restored.items() if k != "digest"})
    return target


def fence(work, target, proof, *, verify_only=False, reject=False):
    # The helper accepts no arbitrary owner and has the public verification keys only.
    manifest = dict(proof, dsn=target.dsn, system=target.inspect()["system_id"], verifyOnly=verify_only)
    env = {**os.environ, "LAMP_RESTORE_FIXTURE": "1", "LAMP_IDENTITY_JWKS_FILE": str(work / "keys/jwks.json")}
    result = subprocess.run([work / "fence", "-test.run=^TestPostgresRestoreFence$", "-test.v"],
                            input=json.dumps(manifest), capture_output=True, text=True, timeout=30, env=env)
    if reject:
        check(result.returncode != 0 and "invalid drill evidence" in result.stdout and
              target.sql("SELECT count(*) FROM erasure_jobs") == "0", "invalid export must fail closed")
    else:
        check(result.returncode == 0 and "--- PASS: TestPostgresRestoreFence" in result.stdout,
              "offline fence or receipt verification failed")


def exercise(work, bindings):
    source = Primary(bindings)
    cell = Cell(work, bindings)
    with cell.serve(source.dsn) as model:
        sessions = cell.seed()
        snapshot = source.snapshot(6, 12)
        check(model.calls == 6, "unexpected inference during seeding")
        started = time.monotonic()
        archive = source.archive("pg_dump", "--format=custom")
        check(archive.startswith(b"PGDMP"), "expected a custom archive")
        emit("backup", dump_ms=elapsed(started), archive_bytes=len(archive), owners=3, tenants=2,
             primary_sessions=3, tasks=3, completed_runs=6)
        lost = cell.turn("east", sessions["east", "primary"][0], "after-backup")
        source.snapshot(6, 14)
        job = cell.erase()
        original = source.wait_for_receipt("source_erasure")
        check(original["job"] == job, "unexpected source job")
        cell.verify_receipt(original)
        source.snapshot(4, 10)

    # Only SQL is restored. Keep this run's bound MinIO and Valkey online.
    with services(objects=False) as other:
        target = restore(source, other, archive, snapshot)
        fence(work, target, dict(original, digest="0" * 64), reject=True)
        fence(work, target, dict(original, completed=original["completed"] + 1), reject=True)
        fence(work, target, original)
        emit("fenced_offline", rejected_exports=2, bootstrap_blocked=True, replay_idempotent=True)
        with contextlib.ExitStack() as stack:
            cell.scheduler(stack, target.dsn, free_ports(1)[0])
            replay = target.wait_for_receipt("target_erasure")
        check(replay["job"] != original["job"] and replay["digest"] == original["digest"],
              "expected fresh evidence for the same owner")
        fence(work, target, replay, verify_only=True)
        final = target.snapshot(4, 8)
        check(final["jobs"] == final["bff_tombstones"] == 1, "incomplete replay")
        emit("ready_to_serve", verified_receipts=2, preserved_sessions=4, erased_sessions=2,
             preserved_runs=4, erased_runs=2, bff_tombstones=1)
        # Only now allow a normal worker or API to see the recovered database.
        start = time.monotonic()
        with cell.serve(target.dsn) as model:
            cell.verify_receipt(replay)
            denied = cell.verify(sessions, lost, model)
            target.snapshot(4, 10)
            emit("verified", startup_and_checks_ms=elapsed(start), denied_reads=denied, duplicate_runs=0,
                 expected_post_backup_runs_lost=1, resumed_turns=1, resumed_model_calls=model.calls)


def build(work):
    subprocess.run(["go", "build", "-mod=readonly", "-p=2", "-o", str(work) + "/",
                    "./cmd/lamp-gateway", "./cmd/lamp-runtime", "./cmd/lamp-scheduler", "./cmd/lamp-app",
                    "./deploy/identity"], cwd=ROOT, check=True, timeout=600)
    subprocess.run([work / "identity", "-out", work / "keys"], check=True, timeout=30)
    subprocess.run(["go", "test", "-c", "-mod=readonly", "-p=2", "-o", work / "fence", "./pkg/compliance"],
                   cwd=ROOT, check=True, timeout=600)


def main():
    argparse.ArgumentParser(description=__doc__).parse_args()
    start = time.monotonic()
    ensure_local()
    clean = {k: v for k, v in os.environ.items() if not k.startswith(("LAMP_", "PG", "OTEL_"))}
    with patch.dict(os.environ, {**clean, "GOMAXPROCS": "2"}, clear=True), \
            tempfile.TemporaryDirectory(prefix="lamp-restore-") as folder:
        work = Path(folder)
        build(work)
        emit("config", topology="single_host_loopback", archive="logical", object_and_cache="same_cell")
        with services() as bindings:
            exercise(work, bindings)
    emit("summary", passed=True, elapsed_ms=elapsed(start))


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    try:
        main()
    except Exception as error:
        # Raw service logs, signed receipts and database errors stay out of JSONL.
        emit("summary", passed=False, error=type(error).__name__)
        sys.exit(1)
