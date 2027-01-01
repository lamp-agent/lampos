#!/usr/bin/env python3
"""Exercise two local lampd binaries through an upgrade and rollback on PostgreSQL 0045."""

import argparse
import contextlib
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import signal
import subprocess
import sys
import tempfile
import time
from unittest.mock import patch

from application_rollout_probe import LocalChat, Room, Script, reason
from golden_services import docker, services
from phase4_recovery import (SkillObjects, base, call, check, free_ports, listen, recovery_companion,
                             request, sse, status, until)
from postgres_restore import Primary, elapsed
from runtime_capacity import ensure_local, valkey_snapshot

PREVIOUS, CANDIDATE = "1.10.0", "1.11.0"
SCHEMA = 45


def emit(stage, **fields):
    print(json.dumps(dict(protocol="lamp-application-rollout-v1", stage=stage,
                          at=datetime.now(timezone.utc).isoformat(timespec="milliseconds"), **fields),
                     allow_nan=False, separators=(",", ":"), sort_keys=True), flush=True)


def arguments(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for name, version in (("previous", PREVIOUS), ("candidate", CANDIDATE)):
        parser.add_argument("--" + name, type=Path, required=True, help=f"trusted Linux lampd v{version}")
        parser.add_argument("--" + name + "-sha256", help="verify the private copy before executing it")
    opts = parser.parse_args(argv)
    pins = [opts.previous_sha256, opts.candidate_sha256]
    if any(p is not None for p in pins) and not all(re.fullmatch("[a-f0-9]{64}", p or "") for p in pins):
        parser.error("supply both SHA-256 digests in lowercase hex or omit both")
    return opts


def binaries(work, env, opts):
    paths, digests = {}, {}
    for version, source, pin in ((PREVIOUS, opts.previous, opts.previous_sha256),
                                 (CANDIDATE, opts.candidate, opts.candidate_sha256)):
        check(source.is_file() and os.access(source, os.X_OK), "expected_executable")
        path = work / ("lampd-" + version)
        digest = hashlib.sha256()
        with source.open("rb") as src, path.open("xb") as dst:
            for buf in iter(lambda: src.read(1 << 20), b""):
                digest.update(buf)
                dst.write(buf)
        path.chmod(0o500)
        paths[version], digests[version] = path, digest.hexdigest()
        check(pin is None or pin == digests[version], "binary_digest_mismatch")
    check(len(set(digests.values())) == 2, "identical_binaries")
    for version, path in paths.items():
        r = subprocess.run([path, "--version"], cwd=work, env=env, timeout=10, capture_output=True)
        check(r.returncode == 0 and r.stdout.strip() == ("LampOS v" + version).encode(), "binary_version_mismatch")
    emit("inputs", binaries=digests, digest_pins=opts.previous_sha256 is not None, schema=SCHEMA,
         topology="single_host_loopback", inference="local_scripted_http")
    return paths


def credentials(work, env, binary):
    directory = work / "identity"
    subprocess.run([binary, "init", "--provider", "loopback", "--output-dir", directory], cwd=work,
                   env=env, timeout=15, check=True, capture_output=True)
    keys = directory / "keys"
    result = {"LAMP_IDENTITY_JWKS_FILE": str(keys / "jwks.json")}
    for role in ("gateway", "runtime", "realtime"):
        result["LAMP_" + role.upper() + "_SIGNING_KEY_FILE"] = str(keys / (role + ".json"))
    # Read only these generated values. Never source the file or use its provider settings.
    names = {"LAMP_CALL_SIGNING_KEY", "LAMP_ENVELOPE_KEYS", "LAMP_REASONING_KEYS"}
    for line in (directory / ".env").read_text().splitlines():
        key, _, value = line.partition("=")
        if key in names:
            result[key] = value.strip("'")
    check(all(result.get(key) for key in names), "incomplete_local_identity")
    return result


def config(port, model, objects):
    return {
        "listen": f"127.0.0.1:{port}",
        "storage": {"driver": "postgres"},
        "dispatch": {"max_workers": 1},
        "durable": {"lease_ttl": "5s", "heartbeat_interval": "500ms", "poll_interval": "75ms",
                    "drain_step_timeout": "12s"},
        "object_storage": {"endpoint": base(objects.server_port), "bucket": "fixture",
                           "access_key_env": "LAMP_FAKE_S3_ACCESS", "secret_key_env": "LAMP_FAKE_S3_SECRET"},
        "profiles": {"primary": {"tool_names": ["current_time"]}},
        "passwordless_bootstrap": [{"tenant_id": "roll-" + key, "user_id": "same-subject", "handle": key,
                                    "token_env": "LAMP_ROLL_" + key.upper()} for key in ("owner", "other")],
        "providers": {
            "endpoints": {
                "chat": {"protocol": "openai-chat", "base_url": base(model.server_port) + "/v1",
                         "model": "rollout-local", "timeout": "60s", "max_concurrency": 1},
                "fixture": {"protocol": "loopback", "model": "fixture", "timeout": "5s", "max_concurrency": 1},
            },
            "routes": {role: ["fixture" if role in ("dot.realtime", "memory.embedding") else "chat"]
                       for role in ("dot.chat", "dot.compactor", "subagent.worker", "dot.realtime",
                                    "memory.embedding", "eval.judge")},
        },
    }


@dataclass
class Node:
    label: str
    version: str
    origin: str
    proc: subprocess.Popen

    def close(self):
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(12)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(5)


def transition(states, epoch, graceful):
    # The newer fence must claim the exact step the older worker handed off.
    step = 2 if graceful else 4
    expected = [("RUNNING", epoch, step)]
    if graceful:
        expected.append(("QUEUED", epoch, step))
    expected.append(("RUNNING", epoch + 1, step))
    check(any(states[i:i + len(expected)] == expected for i in range(len(states))), "missing_journal_transition")


def check_claim(before, after, graceful):
    check(before["status"] == after["status"] == "RUNNING" and before["lease_owner"] and
          after["lease_owner"] and before["lease_owner"] != after["lease_owner"] and
          after["lease_epoch"] == before["lease_epoch"] + 1, "invalid_lease_fence")
    check(before["checkpoint_step"] == (1 if graceful else 4) and after["checkpoint_step"] == 4,
          "unexpected_checkpoint")
    if not graceful:
        expiry = datetime.fromisoformat(before["lease_expires_at"].replace("Z", "+00:00"))
        claimed = datetime.fromisoformat(after["updated_at"].replace("Z", "+00:00"))
        check(claimed >= expiry, "early_takeover")


class Drill:
    def __init__(self, stack, work, paths, env, bindings):
        self.stack, self.work, self.paths = stack, work, paths
        self.pg = Primary(bindings)
        self.cache = bindings["LAMP_TEST_VALKEY_ADDR"]
        self.db = self.pg.inspect()
        self.generation = None
        self.script = Script()
        self.objects = stack.enter_context(listen(SkillObjects, objects={}))
        self.env = {
            **env, "LAMP_POSTGRES_DSN": self.pg.dsn, "LAMP_APP_POSTGRES_DSN": self.pg.dsn,
            "LAMP_VALKEY_URL": "redis://" + self.cache + "/0", "LAMP_PGPOOL_MAX_CONNS": "6",
            "LAMP_PG_LOCK_POOL_MAX_CONNS": "2", "LAMP_FAKE_S3_ACCESS": "fixture",
            "LAMP_FAKE_S3_SECRET": "unused-fixture",
            "LAMP_ROLL_OWNER": secrets.token_hex(32), "LAMP_ROLL_OTHER": secrets.token_hex(32),
        }
        self.check_storage()

    def check_storage(self):
        check(self.pg.inspect()["system_id"] == self.db["system_id"] and
              self.pg.sql("SELECT version,min_binary_version FROM lamp_schema_version WHERE id=1") == "45|44",
              "database_or_schema_changed")

    def check_cache(self):
        cache = valkey_snapshot(self.cache)
        check(cache["version"].startswith("8.") and self.generation in (None, cache["generation_sha256"]),
              "cache_generation_changed")
        self.generation = cache["generation_sha256"]
        return cache["version"]

    def start(self, version, label):
        start = time.monotonic()
        model = self.stack.enter_context(listen(LocalChat, script=self.script, node=label))
        directory = self.work / label
        directory.mkdir()
        port = free_ports(1)[0]
        cfg = directory / "lamp.json"
        cfg.write_text(json.dumps(config(port, model, self.objects)))
        process = subprocess.Popen([self.paths[version], "--config", cfg, "--roles=all"], env=self.env,
                                   cwd=directory, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                   stderr=subprocess.DEVNULL)
        node = Node(label, version, base(port), process)
        self.stack.callback(node.close)

        def ready():
            check(process.poll() is None, "process_exited_during_startup")
            return status(node.origin + "/readyz") == 200

        until(ready, "lampd readiness", 25)
        emit("ready", node=label, version=version, startup_ms=elapsed(start), postgres=self.db["version"],
             vector=self.db["vector"], valkey=self.check_cache())
        return node

    def login(self, node):
        def signin(key):
            ticket = {"handle": key, "bootstrap_token": self.env["LAMP_ROLL_" + key.upper()]}
            return call(node.origin + "/bff/v1/auth/passwordless", data=ticket)["access_token"]

        self.owner, self.other = signin("owner"), signin("other")
        sid = call(node.origin + "/bff/v1/me", token=self.owner)["primary_session"]["id"]
        self.primary = Room(sid, self.owner, self.other)
        agent = recovery_companion(node.origin, self.owner, ["current_time"]).removesuffix("/messages")
        self.agent = agent.removeprefix(node.origin)
        companion = call(agent + "/sessions", token=self.owner, data={})["id"]
        check(sid != companion, "companion_alias")
        self.jobs = Room(companion, self.owner, self.other)

    def read(self, node):
        origin = node.origin
        ticket = {"handle": "owner", "bootstrap_token": self.env["LAMP_ROLL_OWNER"]}
        check(status(origin + "/bff/v1/auth/passwordless", data=ticket) == 401, "bootstrap_reused")
        check(call(origin + "/bff/v1/me", token=self.owner)["primary_session"]["id"] == self.primary.sid
              and call(origin + "/bff/v1/me", token=self.other)["primary_session"]["id"] != self.primary.sid
              and call(origin + self.agent + "/sessions", token=self.owner, data={})["id"] == self.jobs.sid,
              "owner_or_session_changed")
        self.primary.replay(origin, *self.primary.turns)
        self.primary.verify(origin)

    def write(self, node):
        marker = "primary-" + node.label
        self.script.expect(node.label, marker, prior=tuple(t.marker for t in self.primary.turns))
        turn = self.primary.submit(node.origin, marker)
        self.primary.completed(node.origin, turn)
        self.primary.replay(node.origin, turn)
        self.primary.verify(node.origin)
        self.script.verify()
        self.check_storage()
        self.check_cache()
        count = len(self.primary.turns) + len(self.jobs.turns)
        events = len(self.primary.history) + len(self.jobs.history)
        queued = sum(t.queued for t in self.jobs.turns)
        totals = json.loads(self.pg.sql("""
            SELECT json_build_array((SELECT count(*) FROM agent_runs),
                (SELECT count(*) FROM agent_runs WHERE status='COMPLETED' AND lease_owner IS NULL),
                (SELECT count(*) FROM session_events),
                (SELECT count(*) FROM session_turn_queue),
                (SELECT count(*) FROM session_turn_queue WHERE status='DISPATCHED'),
                (SELECT count(*) FROM lamp_app.events))
        """))
        projected = sum(len(r.view) + len(r.im) for r in (self.primary, self.jobs))
        check(totals == [count, count, events, queued, queued, projected], "durable_ledger_mismatch")
        emit("verified", node=node.label, version=node.version, completed_runs=count, canonical_events=events,
             primary_head=len(self.primary.history), companion_head=len(self.jobs.history),
             bff_events=projected, model_requests=self.script.calls)

    def switch(self, old, *, graceful):
        label, version = ("upgrade", CANDIDATE) if graceful else ("rollback", PREVIOUS)
        room, script = self.jobs, self.script
        marker, queued = "clock-" + label, "queued-" + label
        prior = tuple(t.marker for t in room.turns)
        first = script.expect(old.label, marker, "clock", pause=graceful, prior=prior)
        if not graceful:
            first = script.expect(old.label, marker, "abandon", pause=True, prior=prior)
        resume = script.expect(label, marker, "resume", pause=True, prior=prior)
        script.expect(label, queued, prior=(*prior, marker))
        active = room.submit(old.origin, marker)
        script.await_step(first)
        pending = room.submit(old.origin, queued, queued=True)
        room.pending(old.origin, pending)
        notice = room.stream_until(old.origin, pending.run, "ui.queue.updated")
        check(notice["data"]["item_id"] == pending.run and notice["data"]["status"] == "PENDING",
              "wrong_pending_notification")
        bff_cursor = len(room.view)
        original = room.run(old.origin, active)
        new = self.start(version, label)
        self.read(new)
        room.check_prefix(new.origin)
        room.replay(new.origin, active, pending)
        room.pending(new.origin, pending)
        before = room.run(new.origin, active)
        check(before["lease_owner"] == original["lease_owner"] and
              before["lease_epoch"] == original["lease_epoch"] and not resume.entered.is_set(),
              "live_lease_stolen")
        start = time.monotonic()
        if graceful:
            old.proc.terminate()
            until(lambda: status(old.origin + "/readyz") == 503, "draining readiness", 3)
            check(status(old.origin + "/healthz") == 200, "lost_drain_liveness")
            first.release.set()
            check(old.proc.wait(15) == 0, "drain_failed")
        else:
            old.proc.kill()
            check(old.proc.wait(5) == -signal.SIGKILL, "crash_failed")
            first.release.set()
        exit_ms = elapsed(start)
        script.await_step(resume)
        after = room.run(new.origin, active)
        resume_ms = round((resume.observed - start) * 1000)
        check(resume.observed >= start, "early_model_resume")
        check_claim(before, after, graceful)
        if not graceful:
            check(first.receipt == resume.receipt and first.receipt, "tool_result_replaced")
        room.pending(new.origin, pending)
        resume.release.set()
        room.completed(new.origin, active, pending)
        room.replay(new.origin, *room.turns)
        room.verify(new.origin)
        done = room.run(new.origin, active)
        check(done["checkpoint_step"] == 5 and done["lease_epoch"] == after["lease_epoch"],
              "unexpected_final_checkpoint")
        check(room.run(new.origin, pending)["lease_epoch"] == 1, "unexpected_queue_retry")
        with request(new.origin + "/v1" + room.path + "/events", token=self.owner) as response:
            journal_cursor = int(response.headers["X-Stream-Cursor"])
        journal = sse(new.origin + "/v1" + room.path + "/stream", self.owner, 0, journal_cursor)
        states = [(e["data"]["status"], e["data"]["lease_epoch"], e["data"]["checkpoint_step"])
                  for e in journal if e.get("run_id") == active.run and e["type"] == "run.status"]
        transition(states, before["lease_epoch"], graceful)
        emit("handover", direction=label, previous=old.version, next=version,
             signal="SIGTERM" if graceful else "SIGKILL", overlap_read=True, signal_to_exit_ms=exit_ms,
             signal_to_resumed_model_ms=resume_ms,
             bff_resume_cursor=bff_cursor, bff_final_cursor=len(room.view),
             epochs=[before["lease_epoch"], after["lease_epoch"]], transferred_step=2 if graceful else 4,
             completed_step=done["checkpoint_step"], pending_completed=1, tool_receipts=1,
             prior_tool_result_preserved=True if not graceful else None)
        self.write(new)
        return new

    def run(self):
        try:
            old = self.start(PREVIOUS, "initial")
            self.login(old)
            self.write(old)
            new = self.switch(old, graceful=True)
            final = self.switch(new, graceful=False)
            final.proc.terminate()
            check(final.proc.wait(15) == 0, "final_drain_failed")
            self.script.verify()
            rooms = self.primary, self.jobs
            runs, events = sum(len(r.turns) for r in rooms), sum(len(r.history) for r in rooms)
            queued = sum(t.queued for room in rooms for t in room.turns)
            check((runs, events, queued, self.script.calls) == (7, 18, 2, 10), "incomplete_workload")
            return {"version_path": [old.version, new.version, final.version], "queued_runs": queued,
                    "completed_runs": runs, "canonical_events": events,
                    "idempotent_replays": sum(r.replays for r in rooms),
                    "denied_foreign_reads": sum(r.denied for r in rooms), "model_requests": self.script.calls}
        except Exception:
            check(not self.script.failed, self.script.failed)
            raise
        finally:
            self.script.unblock()


def main():
    opts = arguments()
    start = time.monotonic()
    try:
        ensure_local()
        for image in ("pgvector/pgvector:pg17", "valkey/valkey:8-alpine"):
            docker("image", "inspect", "--format", "{{.Id}}", image, timeout=10)
        with tempfile.TemporaryDirectory(prefix="lamp-rollout-") as folder:
            work = Path(folder).resolve()
            env = {"PATH": os.defpath, "HOME": str(work), "GOMAXPROCS": "1", "GOMEMLIMIT": "96MiB"}
            paths = binaries(work, env, opts)
            env.update(credentials(work, env, paths[PREVIOUS]))
            clean = {k: v for k, v in os.environ.items() if not k.startswith(("LAMP_", "PG", "OTEL_"))}
            with patch.dict(os.environ, clean, clear=True), contextlib.ExitStack() as stack:
                bindings = stack.enter_context(services(objects=False, through_schema=SCHEMA, small_storage=True))
                totals = Drill(stack, work, paths, env, bindings).run()
        emit("summary", passed=True, elapsed_ms=elapsed(start), **totals)
    except Exception as exc:
        # Do not copy process logs, credentials or database errors into the report.
        emit("summary", passed=False, elapsed_ms=elapsed(start), reason=reason(exc))
        return 1
    return 0


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    if hasattr(signal, "SIGALRM"):
        def expired(*_):
            raise TimeoutError("rollout deadline")

        signal.signal(signal.SIGALRM, expired)
        signal.alarm(240)
    sys.exit(main())
