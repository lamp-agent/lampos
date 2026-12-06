"""Public Canvas and generated media acceptance on real, independently running services.

Uses the PostgreSQL, Valkey and S3 fixtures from ci.yml. Both provider HTTP
servers are local fixtures. No external generation service or API key is needed.
"""

import base64
import contextlib
import hashlib
import io
import json
import os
import queue
import socket
import struct
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
import wave
import zlib
from collections import Counter
from concurrent.futures import Future
from pathlib import Path

from phase4_recovery import (
    HTTP, ROOT, Model, QuietHTTP, base, call, check, cluster, database,
    free_ports, listen, request, start, status, until,
)
from phase11_interaction import start_app
from phase12_paas import table_count


def png(color):
    def chunk(kind, data):
        return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", zlib.crc32(kind + data))
    return (b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">2I5B", 2, 1, 8, 2, 0, 0, 0))
            + chunk(b"IDAT", zlib.compress(b"\0" + bytes(color) * 2)) + chunk(b"IEND", b""))


def wav():
    target = io.BytesIO()
    with wave.open(target, "wb") as audio:
        audio.setparams((1, 2, 8000, 0, "NONE", "not compressed"))
        audio.writeframes(b"\0\0" * 800)
    return target.getvalue()


DOCUMENT = "\n".join("Line " + str(i) for i in range(1, 21))
ASSETS = {"image": png([2, 17, 90]), "edit": png([19, 66, 241]), "audio": wav(),
          "video": (ROOT / "providers/mediagen/testdata/mock.mp4").read_bytes()}
COMMANDS = ("create", "merge", "conflict", "image", "edit", "audio", "video", "available")


class GenerationAPI(QuietHTTP):
    def body(self):
        if self.headers.get("Transfer-Encoding", "").lower() != "chunked":
            return self.rfile.read(int(self.headers["Content-Length"]))
        # Go streams multipart reference images with chunked transfer encoding.
        data = bytearray()
        while True:
            size = int(self.rfile.readline().split(b";")[0].strip(), 16)
            if not size:
                self.rfile.readline()
                return bytes(data)
            check(len(data) + size <= 1 << 20, "unexpected upload size")
            data.extend(self.rfile.read(size))
            check(self.rfile.read(2) == b"\r\n", "invalid chunk terminator")

    def reply(self, data, mime="application/json"):
        if not isinstance(data, bytes):
            data = json.dumps(data).encode()
        self.send_response(200)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        data = self.body()
        with self.server.lock:
            self.server.counts[self.path] += 1
        if self.path == "/v1/images/generations":
            q = json.loads(data)
            check(q["size"] == "1024x1024" and q["quality"] == "high", "generation options lost")
            self.reply({"data": [{"b64_json": base64.b64encode(ASSETS["image"]).decode()}]})
        elif self.path == "/v1/images/edits":
            check("multipart/form-data" in self.headers["Content-Type"] and ASSETS["image"] in data,
                  "image edit did not receive the original artifact bytes")
            self.reply({"data": [{"b64_json": base64.b64encode(ASSETS["edit"]).decode()}]})
        elif self.path == "/v1/audio/speech":
            check(json.loads(data)["input"] == "synthetic narration", "narration request lost")
            self.reply(ASSETS["audio"], "audio/wav")
        elif self.path == "/v1/videos":
            check(json.loads(data)["seconds"] == "4" and self.headers.get("Idempotency-Key"),
                  "video job omitted its duration or stable key")
            self.reply({"id": "example-video-job"})
        else:
            self.send_error(404)

    def do_GET(self):
        with self.server.lock:
            self.server.counts[self.path] += 1
        if self.path == "/v1/videos/example-video-job":
            self.reply({"id": "example-video-job",
                        "status": "succeeded" if self.server.release.is_set() else "in_progress"})
        elif self.path == "/v1/videos/example-video-job/content" and self.server.release.is_set():
            self.reply(ASSETS["video"], "video/mp4")
        else:
            self.send_error(404)


def tool_payload(value, field):
    """Find a typed tool payload even when carried in a provider text part."""
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return None
    if isinstance(value, dict):
        if field in value:
            return value
        values = value.values()
    elif isinstance(value, list):
        values = value
    else:
        return None
    return next((r for item in values if (r := tool_payload(item, field)) is not None), None)


class StudioModel(Model):
    def do_POST(self):
        turn = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        try:
            self.response(turn)
        except Exception as err:
            self.server.errors.put(err)
            self.frame({"content": "Fixture could not complete this turn."}, "stop")
        self.wfile.write(b"data: [DONE]\n\n")

    def response(self, turn):
        prompts = [json.dumps(m["content"]) for m in turn["messages"] if m["role"] == "user"]
        kind = next(where for prompt in reversed(prompts) for where in COMMANDS if "studio-" + where in prompt)
        with self.server.lock:
            self.server.calls[kind] += 1
            n = self.server.calls[kind]
            prefix = next(m for m in turn["messages"] if m["role"] == "system")
            if kind == "create" and n == 1:
                self.server.results["prefix"] = prefix
            if kind == "merge" and n == 1:
                check(prefix == self.server.results["prefix"], "selection changed the static system prefix")
        def invoke(name, args):
            self.frame({"tool_calls": [{"index": 0, "type": "function", "id": f"studio-{kind}-{n}",
                "function": {"name": name, "arguments": json.dumps(args)}}]}, "tool_calls")
        def finish(text):
            self.frame({"content": text}, "stop")
        if kind == "available":
            finish("The worker is available.")
            return
        if n == 1 and kind in ("merge", "conflict"):
            self.server.entered[kind].set()
            check(self.server.released[kind].wait(45), "human edit did not reach the gateway")
        if n == 1 and kind == "create":
            invoke("canvas_create", {"title": "Concurrent draft", "kind": "markdown", "content": DOCUMENT})
            return
        if n == 1 and kind in ("image", "edit", "audio", "video"):
            args = {"modality": "image_edit" if kind == "edit" else kind, "prompt": "synthetic " + kind}
            if kind == "image":
                args.update(size="1024x1024", quality="high")
            elif kind == "edit":
                args.update(reference_artifact_ids=[self.server.results["image"]["artifact_id"]])
            elif kind == "audio":
                args.update(prompt="synthetic narration")
            else:
                args.update(duration_sec=4)
            invoke("generate_media", args)
            return
        if n == 1 and kind in ("merge", "conflict"):
            if kind == "merge":
                check("Selected lines 18-18" in prompts[-1] and "18 | Line 18" in prompts[-1],
                      "model did not receive the verified selection at its dynamic tail")
            line, rev = (18, 1) if kind == "merge" else (10, 3)
            invoke("canvas_patch", {"canvas_id": self.server.results["create"]["canvas_id"], "base_revision": rev,
                   "operations": [{"start_line": line, "end_line": line, "replacement": f"Agent line {line}"}]})
            return
        reply = next(m["content"] for m in reversed(turn["messages"]) if m["role"] == "tool")
        if kind == "conflict" and n == 2:
            conflict = tool_payload(reply, "current_revision")
            check(conflict and conflict["code"] == "CONFLICT" and conflict["current_revision"] == 4 and
                  "User line 10" in conflict["lines"], "missing conflict and fresh line context")
            self.server.results["conflict_context"] = conflict
            invoke("canvas_patch", {"canvas_id": self.server.results["create"]["canvas_id"], "base_revision": 4,
                   "operations": [{"old_str": "User line 10", "new_str": "User line 10, reconciled"}]})
            return
        value = tool_payload(reply, "canvas_id" if kind in ("create", "merge", "conflict") else "artifact_id")
        check(value is not None, "missing " + kind + " tool result: " + str(reply)[:500])
        self.server.results[kind] = value
        finish(value.get("markdown_tag", "Edit completed."))


def put(url, owner, data, operation):
    body = json.dumps(data).encode()
    rq = urllib.request.Request(url, data=body, method="PUT", headers={"Content-Type": "application/json",
        "Authorization": "Bearer " + owner, "Idempotency-Key": operation})
    with HTTP.open(rq, timeout=10) as response:
        return json.load(response)


def observe(url, events, stop, *, token=None, headers=None):
    opened = Future()

    def follow():
        cursor = 0
        try:
            while not stop.is_set():
                try:
                    auth = {**(headers or {}), "Last-Event-ID": str(cursor)}
                    with request(url, token=token, headers=auth, timeout=120) as response:
                        check(response.status == 200 and response.headers.get_content_type() == "text/event-stream",
                              "BFF did not return an SSE response")
                        if not opened.done():
                            opened.set_result(None)
                        for line in response:
                            if stop.is_set():
                                return
                            if line.startswith(b"id:"):
                                next_cursor = int(line[3:])
                            if line.startswith(b"data:"):
                                check(next_cursor > cursor, "reconnected stream repeated a view event")
                                events.put(json.loads(line[5:]))
                                cursor = next_cursor
                except urllib.error.HTTPError as err:
                    if err.code not in (502, 503, 504) or not opened.done():
                        raise
                stop.wait(0.1)
        except Exception as err:
            if opened.done():
                events.put(err)
            else:
                opened.set_exception(err)

    threading.Thread(target=follow, daemon=True).start()
    try:
        opened.result(timeout=10)
    except urllib.error.HTTPError as err:
        raise AssertionError(f"BFF SSE handshake returned HTTP {err.code}") from err
    except TimeoutError as err:
        raise AssertionError("BFF SSE handshake timed out waiting for response headers") from err


def wait_card(events, identity):
    stop = time.monotonic() + 30
    while time.monotonic() < stop:
        item = events.get(timeout=max(0.1, stop - time.monotonic()))
        if isinstance(item, Exception):
            raise item
        if item["type"] == "ui.slot.ready":
            props = item["data"]["props"]
            if identity in (props.get("canvas_id"), props.get("artifact_id")):
                return item["data"]
    raise AssertionError("missing hydrated BFF card")


def quota_units(rid, tenant):
    def digest(value):
        return hashlib.sha256(json.dumps([value], separators=(",", ":")).encode()).hexdigest()
    key = f"lamp:quota:media:{{{digest(tenant)}}}:run:{digest(rid)}"
    host, port = os.environ["LAMP_TEST_VALKEY_ADDR"].rsplit(":", 1)
    with socket.create_connection((host, int(port)), 4) as conn:
        args = [b"HGET", key.encode(), b"units"]
        command = b"*3\r\n" + b"".join(b"$%d\r\n%s\r\n" % (len(a), a) for a in args)
        conn.sendall(command)
        with conn.makefile("rb") as source:
            length = source.readline()
            check(length.startswith(b"$") and int(length[1:]) > 0, "missing media quota debit")
            return int(source.read(int(length[1:])))


def scenario(work, dsn):
    with contextlib.ExitStack() as stack:
        model = stack.enter_context(listen(StudioModel, lock=threading.Lock(), calls=Counter(), results={},
            errors=queue.Queue(), entered={k: threading.Event() for k in ("merge", "conflict")},
            released={k: threading.Event() for k in ("merge", "conflict")}))
        gen = stack.enter_context(listen(GenerationAPI, lock=threading.Lock(), counts=Counter(), release=threading.Event()))
        role_tools = ["canvas_create", "canvas_read", "canvas_patch", "generate_media"]
        sched_port, bff_port = free_ports(2)
        def configure(role, cfg, env):
            cfg["runtime_url"] = base(runtime)
            cfg["scheduler_url"] = base(sched_port)
            cfg["profiles"]["primary"]["tool_names"] = role_tools
            cfg["profiles"]["worker"] = cfg["profiles"]["primary"].copy()
            cfg["durable"].update(lease_ttl="90s", heartbeat_interval="3s")
            cfg["providers"]["endpoints"]["chat"]["timeout"] = "70s"
            for kind, protocol in (("image", "openai-images"), ("audio", "openai-speech"), ("video", "async-video")):
                ep = {"base_url": base(gen.server_port) + "/v1", "model": "test-" + kind,
                      "protocol": protocol, "max_concurrency": 2, "timeout": "15s"}
                if kind == "video":
                    ep["media_idempotent"] = True
                cfg["providers"]["endpoints"][kind] = ep
                cfg["providers"]["routes"]["media." + kind] = [kind]
            cfg["quota"] = {"user_daily_media_units": 50, "app_daily_media_units": 50, "max_run_media_units": 4}
            cfg["object_storage"] = {"access_key_env": "LAMP_TEST_S3_ACCESS_KEY", "secret_key_env": "LAMP_TEST_S3_SECRET_KEY",
                **{k: os.environ["LAMP_TEST_S3_" + k.upper()] for k in ("endpoint", "bucket", "region")}}
            env.update({k: os.environ[k] for k in ("LAMP_TEST_S3_ACCESS_KEY", "LAMP_TEST_S3_SECRET_KEY")})
        mode = "studio-" + uuid.uuid4().hex[:12]
        runtime, _, gateway, _, tickets, launch = cluster(stack, work, dsn, mode, model, configure)
        runtime_process = launch("runtime", "runtime", runtime)
        scheduler_env = {**os.environ, **dict(s.split("=", 1) for s in (work / "keys/scheduler.env").read_text().splitlines()),
            "LAMP_IDENTITY_JWKS_FILE": str(work / "keys/jwks.json"), "LAMP_POSTGRES_DSN": dsn,
            "LAMP_VALKEY_URL": "redis://" + os.environ["LAMP_TEST_VALKEY_ADDR"] + "/0"}
        start(stack, work, "scheduler", "scheduler", {"scheduler": {"listen": f"127.0.0.1:{sched_port}",
              "poll_interval": "100ms", "media_runtime_url": base(runtime)}}, scheduler_env)
        launch("gateway", "gateway", gateway)
        bff, _ = start_app(stack, work, base(gateway), bff_port, model)
        for signal in model.released.values():
            stack.callback(signal.set)
        users = {k: call(bff + "/auth/passwordless", data={"handle": k, "bootstrap_token": v})["access_token"]
                 for k, v in tickets.items()}
        owner, other = users["owner"], users["other"]
        for token in users.values():
            call(bff + "/me", token=token)
        agent = "studio-agent-" + uuid.uuid4().hex[:8]
        front = base(gateway)
        call(front + "/v1/agents", token=owner, data={"agent_id": agent, "archetype": "TASK_SPECIALIST",
             "visibility": "PRIVATE", "version": {"system_prompt": "Use the requested studio tool.",
             "tool_policy": {"allowed_tools": role_tools, "always_loaded_tools": role_tools}, "sandbox_policy": "NONE"}})
        def new_session():
            return call(front + "/v1/agents/" + agent + "/sessions", token=owner, data={})["id"]
        sid, available_sid = new_session(), new_session()
        session = bff + "/sessions/" + sid
        events, stop = queue.Queue(), threading.Event()
        stack.callback(stop.set)
        observe(session + "/stream", events, stop, token=owner)
        def submit(kind, session_id=sid, **extra):
            result = call(bff + "/sessions/" + session_id + "/messages", token=owner,
                         data={"text": "studio-" + kind, **extra}, headers={"Idempotency-Key": "fixture-" + kind})
            return str(uuid.UUID(result["run_id"]))
        def wait(rid, desired="COMPLETED"):
            def inspect():
                if not model.errors.empty():
                    raise model.errors.get_nowait()
                r = call(bff + "/runs/" + rid, token=owner)
                check(r["status"] not in ("FAILED", "CANCELED", "QUARANTINED_POISON_PILL", "WAITING_APPROVAL"),
                      "unexpected run state " + str(r.get("status")) + " " + str(r.get("error_code", "")))
                return r if r["status"] == desired else None
            return until(inspect, "run to reach " + desired, 90)
        wait(submit("create"))
        cid = model.results["create"]["canvas_id"]
        canvas = bff + "/canvases/" + cid + "?session_id=" + sid
        check(call(canvas, token=owner)["content"] == DOCUMENT and wait_card(events, cid)["component_type"] == "canvas",
              "initial canvas document or hydration missing")
        check(status(canvas, token=other) in (403, 404), "foreign owner obtained canvas")
        merge = submit("merge", canvas_selection={"canvas_id": cid, "base_revision": 1,
                       "start_line": 18, "end_line": 18, "selected_text": "Line 18"})
        for kind, rid, expected, line, value in [("merge", merge, 1, 2, "User line 2"),
                                                ("conflict", None, 3, 10, "User line 10")]:
            rid = rid or submit(kind)
            check(model.entered[kind].wait(10), "model missed " + kind + " prompt")
            lines = call(canvas, token=owner)["content"].splitlines()
            lines[line - 1] = value
            saved = put(canvas, owner, {"content": "\n".join(lines), "expected_revision": expected}, "human-" + kind)
            check(saved["current_revision"] == expected + 1, "human CAS save failed")
            model.released[kind].set()
            wait(rid)
            doc = call(canvas, token=owner)
            lines = doc["content"].splitlines()
            check(doc["current_revision"] == expected + 2 and lines[1] == "User line 2" and lines[17] == "Agent line 18",
                  "non-overlapping edits were not retained")
        check(lines[9] == "User line 10, reconciled" and model.results["conflict_context"]["current_revision"] == 4,
              "overlapping edits did not reconcile")
        hist = call(bff + "/canvases/" + cid + "/revisions?session_id=" + sid, token=owner)["revisions"]
        check([r["revision"] for r in hist] == [5, 4, 3, 2, 1], "revision listing is incomplete")
        check(table_count(dsn, "SELECT count(*) FROM run_stream_events WHERE event_type='agent.canvas.created'") == 1
              and table_count(dsn, "SELECT count(*) FROM run_stream_events WHERE event_type='agent.canvas.patched'") == 2
              and table_count(dsn, "SELECT count(*) FROM run_stream_events WHERE event_type='agent.canvas.user_updated'") == 2,
              "public canvas journal missed or repeated a committed edit")
        debits = {}
        for kind in ("image", "edit", "audio", "video"):
            rid = submit(kind)
            if kind == "video":
                wait(rid, "WAITING_REMOTE_JOB")
                check(table_count(dsn, f"SELECT count(*) FROM agent_runs WHERE id='{rid}' AND lease_owner IS NULL"
                                  " AND lease_expires_at IS NULL AND status='WAITING_REMOTE_JOB'") == 1,
                      "parked video retained a lease")
                wait(submit("available", available_sid))
                until(lambda: gen.counts["/v1/videos/example-video-job"] > 0, "scheduler polls pending job", 30)
                runtime_process.kill()
                runtime_process.wait(8)
                launch("runtime", "replacement-runtime", runtime)
                gen.release.set()
            wait(rid)
            artifact = model.results[kind]["artifact_id"]
            card = wait_card(events, artifact)
            wanted_kind = "image" if kind == "edit" else kind
            props = card["props"]
            check(card["component_type"] == wanted_kind and props["artifact_id"] == artifact, "wrong media card")
            if wanted_kind == "image":
                check((props["width"], props["height"]) == (2, 1), "verified dimensions missing")
            access = base(bff_port) + props["access_path"]
            check(status(access, token=other) in (403, 404), "foreign owner minted artifact access")
            ticket = call(access, token=owner)
            url = urllib.parse.urlsplit(ticket["url"])
            check(url.netloc == urllib.parse.urlsplit(os.environ["LAMP_TEST_S3_ENDPOINT"]).netloc and
                  "X-Amz-Signature" in urllib.parse.parse_qs(url.query), "not a scoped S3 signature")
            with request(ticket["url"]) as contents:
                check(contents.read() == ASSETS[kind], "stored media bytes changed")
            debits[kind] = quota_units(rid, mode + "-owner")
        check(debits == dict(image=1, edit=1, audio=1, video=4), "incorrect per-run media quota charges")
        check(all(gen.counts[p] == 1 for p in ["/v1/images/generations", "/v1/images/edits", "/v1/audio/speech",
                  "/v1/videos", "/v1/videos/example-video-job/content"]), "duplicate or missed provider request")
        check(table_count(dsn, "SELECT count(*) FROM pending_media_jobs WHERE state='DONE'") == 1, "missing completion")
        print(json.dumps({"processes": ["lamp-app", "lamp-gateway", "lamp-runtime", "lamp-scheduler"],
            "canvas_revisions": [1, 2, 3, 4, 5], "rebase_lines": [2, 18], "conflicting_line": 10,
            "media_quota_units": debits, "signed_artifacts_verified": len(debits),
            "workers": 1, "second_run_completed_while_video_parked": True, "runtime_replaced_while_parked": True,
            "video_submissions": gen.counts["/v1/videos"]}))


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="lamp-studio-") as directory, database() as dsn:
        work = Path(directory)
        subprocess.run(["go", "build", "-o", directory + "/", "./cmd/lamp-gateway", "./cmd/lamp-runtime",
                        "./cmd/lamp-app", "./cmd/lamp-scheduler"], cwd=ROOT, check=True)
        subprocess.run(["go", "run", "./deploy/identity", "-out", str(work / "keys")], cwd=ROOT, check=True)
        scenario(work, dsn)
