"""Public clients for the disposable logical recovery exercise."""

import contextlib
import hashlib
import json
import os
import secrets
import time
import urllib.request
import uuid
from unittest.mock import patch

from phase4_recovery import HTTP, Model, base, call, check, cluster, free_ports, listen, request, start, status, until
from phase11_interaction import EntityRPC, start_app

OWNERS = {"east": ("restore-team", "same-subject"), "west": ("restore-peer", "same-subject"),
          "retired": ("restore-team", "erase-after-backup"), "admin": ("restore-team", "operator")}


class LocalModel(Model):
    def do_POST(self):
        self.rfile.read(int(self.headers["Content-Length"]))
        self.server.calls += 1
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        self.frame({"content": "Recorded by the local assistant."}, "stop")
        self.wfile.write(b"data: [DONE]\n\n")


class Cell:
    """Keep the original erasure storage binding for a SQL-only recovery."""

    def __init__(self, work, bindings):
        self.work = work
        self.tokens = {label: secrets.token_hex(32) for label in OWNERS}
        self.cache = bindings["LAMP_TEST_VALKEY_ADDR"]
        self.object_env = {k.replace("LAMP_TEST_", "LAMP_"): v for k, v in bindings.items()
                           if k.startswith("LAMP_TEST_S3_")}
        self.common = {
            "LAMP_ERASURE_ENABLED": "true", "LAMP_ERASURE_COMPUTER_URLS": "disabled",
            "LAMP_ERASURE_BFF": "primary", "LAMP_VALKEY_URL": "redis://" + self.cache + "/0",
            "LAMP_IDENTITY_JWKS_FILE": str(work / "keys/jwks.json"),
            "LAMP_ERASURE_ADMINS": json.dumps([dict(zip(("tenant_id", "user_id"), OWNERS["admin"]))]),
        }

    def scheduler(self, stack, dsn, port):
        signing = dict(row.split("=", 1) for row in (self.work / "keys/scheduler.env").read_text().splitlines())
        env = {**os.environ, **self.common, **self.object_env, **signing, "LAMP_POSTGRES_DSN": dsn}
        cfg = {"listen": f"127.0.0.1:{port}", "memory_weave_idle_after": "168h"}
        return start(stack, self.work, "scheduler", "scheduler", {"scheduler": cfg}, env)

    @contextlib.contextmanager
    def serve(self, dsn):
        with contextlib.ExitStack() as stack:
            model = stack.enter_context(listen(LocalModel, calls=0))
            rpc = stack.enter_context(listen(EntityRPC))
            sched, app = free_ports(2)

            def configure(role, cfg, env):
                env.update(self.common, **self.object_env)
                cfg.pop("passwordless_bootstrap")
                cfg["session_cache_ttl"] = "5s"
                cfg["runtime_url"] = base(runtime)
                cfg["scheduler_url"] = base(sched)
                cfg["durable"].update(lease_ttl="30s", heartbeat_interval="3s", poll_interval="250ms")
                cfg["object_storage"] = {"access_key_env": "LAMP_S3_ACCESS_KEY",
                    "secret_key_env": "LAMP_S3_SECRET_KEY",
                    **{k: self.object_env["LAMP_S3_" + k.upper()] for k in ("endpoint", "region", "bucket")}}
                if role == "gateway":
                    cfg["principals"] = []
                    for label, (tenant, user) in OWNERS.items():
                        key = "LAMP_RESTORE_" + label.upper()
                        env[key] = self.tokens[label]
                        cfg["principals"].append({"tenant_id": tenant, "user_id": user, "token_env": key})

            with patch.dict(os.environ, {"LAMP_TEST_VALKEY_ADDR": self.cache}):
                runtime, _, gateway, _, _, launch = cluster(stack, self.work, dsn, "restore", model, configure)
            launch("runtime", "runtime", runtime)
            launch("gateway", "gateway", gateway)
            self.gateway = base(gateway)
            with patch.dict(os.environ, {**self.common, "LAMP_POSTGRES_DSN": dsn}):
                self.app, _ = start_app(stack, self.work, self.gateway, app, rpc)
            self.scheduler(stack, dsn, sched)
            yield model

    def erase(self):
        url = self.gateway + "/v1/agent-api/users/" + OWNERS["retired"][1] + "/erase"
        check(status(url, token=self.tokens["east"]) == 403, "non-admin erasure lookup")
        headers = {"Authorization": "Bearer " + self.tokens["admin"]}
        with HTTP.open(urllib.request.Request(url, data=b"", headers=headers), timeout=12) as reply:
            check(reply.status == 202, "erasure request was not accepted")
            job = json.load(reply)
        check(status(self.app + "/me", token=self.tokens["retired"]) == 403, "old credential still works")
        return str(uuid.UUID(job["job_id"]))

    def verify_receipt(self, manifest):
        url = self.gateway + "/v1/agent-api/users/" + OWNERS["retired"][1] + "/erase"
        result = call(url, token=self.tokens["admin"])
        check(result["phase"] == "COMPLETED" and result["job_id"] == manifest["job"] and
              result["erasure_receipt"] == manifest["receipt"], "admin receipt mismatch")

    def turn(self, owner, sid, message):
        token = self.tokens[owner]
        reply = call(self.app + "/sessions/" + sid + "/messages", token=token,
                     headers={"Idempotency-Key": message}, data={"text": message})
        run = str(uuid.UUID(reply["run_id"]))

        def complete():
            row = call(self.app + "/runs/" + run, token=token)
            check(row["status"] in ("COMPLETED", "QUEUED", "RUNNING"), "turn did not complete")
            return row["status"] == "COMPLETED"

        until(complete, "public completion", 35)
        return run

    def snapshot(self, owner, sid, run):
        token = self.tokens[owner]
        room = self.app + "/sessions/" + sid
        info = call(room, token=token)
        events = call(room + "/events", token=token)
        row = call(self.app + "/runs/" + run, token=token)
        check(row["status"] == "COMPLETED" and row["session_id"] == sid, "run mismatch")
        check([e["role"] for e in events] == ["user", "assistant"], "incomplete public history")
        check(info["last_seq_no"] == info["active_head_seq_no"] == events[-1]["seq_no"], "session head mismatch")
        view = call(room + "/view", token=token)
        check(view.get("events"), "empty BFF journal")
        # IM catch-up is asynchronous during streaming. Read the complete timeline
        # explicitly so that the dump includes both BFF journals for every room.
        timeline = call(room + "/im", token=token)
        check(len(timeline["messages"]) == 2 and not timeline["more"], "incomplete IM timeline")
        return hashlib.sha256(json.dumps([info, events, row, view, timeline], sort_keys=True).encode()).digest()

    def seed(self):
        sessions = {}
        for owner in ("east", "west", "retired"):
            token = self.tokens[owner]
            primary = call(self.app + "/me", token=token)["primary_session"]["id"]
            task = call(self.gateway + "/v1/subsessions", token=token, data={"title": "Recovery check"})["id"]
            for kind, sid in (("primary", primary), ("task", task)):
                sid = str(uuid.UUID(sid))
                msg = "record-" + owner + "-" + kind
                run = self.turn(owner, sid, msg)
                deadline = time.monotonic() + 15
                # Force an actual BFF projection before taking the backup.
                with request(self.app + "/sessions/" + sid + "/stream", token=token, timeout=15) as stream:
                    for line in stream:
                        check(time.monotonic() < deadline, "BFF stream did not finish the turn")
                        if line.startswith(b"data:") and b"COMPLETED" in line:
                            break
                    else:
                        raise AssertionError("BFF stream closed early")
                sessions[owner, kind] = (sid, run, msg, self.snapshot(owner, sid, run))
        check(len({s[0] for s in sessions.values()}) == 6, "owner/session alias")
        return sessions

    def verify(self, sessions, lost_run, model):
        denied = 0
        for (owner, kind), (sid, run, msg, expected) in sessions.items():
            room = self.app + "/sessions/" + sid
            if owner == "retired":
                probes = [owner, "east"]
            else:
                probes = ["west" if owner == "east" else "east", "admin"]
                check(self.snapshot(owner, sid, run) == expected, "public history, run or BFF projection changed")
                check(self.turn(owner, sid, msg) == run, "replayed request created a second run")
            for actor in probes:
                for path in (room + "/events", room + "/view", room + "/im", self.app + "/runs/" + run):
                    check(status(path, token=self.tokens[actor]) in (403, 404), "owner isolation failed")
                    denied += 1
        check(status(self.app + "/me", token=self.tokens["retired"]) == 403, "owner re-registration")
        check(status(self.app + "/runs/" + lost_run, token=self.tokens["east"]) == 404, "snapshot boundary")
        check(model.calls == 0, "a replay invoked the model")
        sid, _, _, _ = sessions["east", "primary"]
        self.turn("east", sid, "continued-after-restore")
        events = call(self.app + "/sessions/" + sid + "/events", token=self.tokens["east"])
        check(len(events) == 4 and events[2]["seq_no"] == events[1]["seq_no"] + 1 and model.calls == 1,
              "new turn broke history or inference count")
        return denied
