"""Process-level recovery acceptance on Linux, using a disposable PostgreSQL DB.

Export LAMP_TEST_POSTGRES_DSN (CREATEDB), LAMP_TEST_VALKEY_ADDR and optionally
LAMP_TEST_PG_CONTAINER (use psql inside this container). Run with python3.
"""

import base64
import contextlib
import http.client
import json
import os
import secrets
import signal
import socket
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
HTTP = urllib.request.build_opener(urllib.request.ProxyHandler({}))
LOOPBACK = "127.0.0.1"
# One disposable KEK across all writers, restarts and delivery workers in this test process.
FIXTURE_ENVELOPE = json.dumps({"active": "fixture", "keys": {"fixture": base64.b64encode(secrets.token_bytes(32)).decode()}})


def check(value, detail):
    if not value:
        raise AssertionError(detail)


def until(probe, detail, seconds=15):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        result = probe()
        if result:
            return result
        time.sleep(0.025)
    raise AssertionError("timed out: " + detail)


def base(port):
    return f"http://{LOOPBACK}:{port}"


def free_ports(count):
    with contextlib.ExitStack() as stack:
        sockets = [stack.enter_context(socket.socket()) for _ in range(count)]
        for sock in sockets:
            sock.bind((LOOPBACK, 0))
        return [sock.getsockname()[1] for sock in sockets]


def request(url, data=None, token=None, headers=None, timeout=10):
    values = dict(headers or {})
    if token:
        values["Authorization"] = "Bearer " + token
    if data is not None:
        values["Content-Type"] = "application/json"
        data = json.dumps(data).encode()
    return HTTP.open(urllib.request.Request(url, data=data, headers=values), timeout=timeout)


def call(url, **kwargs):
    try:
        with request(url, **kwargs) as response:
            return json.load(response)
    except urllib.error.HTTPError as err:
        token = kwargs.get("token")
        if err.code == 401 and token and token.count(".") == 2:
            payload = token.split(".")[1]
            claims = json.loads(base64.urlsafe_b64decode(payload + "==="))
            now = int(time.time())
            raise AssertionError(
                f"issued access token rejected; age={now - claims['iat']}s, remaining={claims['exp'] - now}s"
            ) from err
        raise


def status(url, **kwargs):
    try:
        with request(url, **kwargs) as response:
            return response.status
    except urllib.error.HTTPError as err:
        with err:
            return err.code
    except (urllib.error.URLError, ConnectionError):
        return 0


def recovery_companion(front, token, tools, *, mcp_servers=(), code_mode=False, computer=False):
    call(front + "/v1/me/bootstrap", token=token, data={})
    agent = "recovery-" + uuid.uuid4().hex
    call(front + "/v1/agents", token=token, data={
        "agent_id": agent, "archetype": "COMPANION", "visibility": "PRIVATE",
        "version": {
            "system_prompt": "Use the configured recovery test tools for this request.",
            "harness_defaults": {"max_steps": 8, "code_mode_enabled": code_mode},
            "tool_policy": {"allowed_tools": tools, "allowed_mcp_servers": list(mcp_servers)},
            "sandbox_policy": "PERSONAL_COMPUTER" if computer else "NONE",
        },
    })
    agent_url = front + "/v1/agents/" + agent
    call(agent_url + "/sessions", token=token, data={})
    return agent_url + "/messages"


@contextlib.contextmanager
def database():
    src = urllib.parse.urlsplit(os.environ["LAMP_TEST_POSTGRES_DSN"])
    original = urllib.parse.unquote(src.path.lstrip("/"))
    name = "lamp_recovery_" + uuid.uuid4().hex

    def sql(db, statement):
        env = dict(os.environ)
        if os.environ.get("LAMP_TEST_PG_CONTAINER"):
            cmd = [
                "docker",
                "exec",
                "-i",
                os.environ["LAMP_TEST_PG_CONTAINER"],
                "psql",
                "-U",
                urllib.parse.unquote(src.username),
                "-d",
                db,
            ]
        else:
            env["PGPASSWORD"] = urllib.parse.unquote(src.password or "")
            authority = src.netloc.split("@")[-1]
            if src.username:
                authority = src.username + "@" + authority
            cmd = ["psql", "-d", src._replace(netloc=authority, path="/" + db).geturl()]
        subprocess.run(
            cmd + ["-X", "-q", "-v", "ON_ERROR_STOP=1"],
            input=statement,
            env=env,
            text=True,
            check=True,
            stdout=subprocess.DEVNULL,
        )

    sql(original, f"CREATE DATABASE {name};")
    try:
        for migration in sorted((ROOT / "deploy/postgres/migrations").glob("*.up.sql")):
            sql(name, migration.read_text())
        yield src._replace(path="/" + name).geturl()
    finally:
        sql(original, f"DROP DATABASE {name};")


@contextlib.contextmanager
def listen(handler, **state):
    server = ThreadingHTTPServer((LOOPBACK, 0), handler)
    for key, value in state.items():
        setattr(server, key, value)
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
    thread.start()
    try:
        yield server
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


class QuietHTTP(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass


class SkillObjects(QuietHTTP):
    """A loopback object fixture for deterministic skill publication at startup."""

    def do_PUT(self):
        size = int(self.headers["Content-Length"])
        if not self.path.startswith("/fixture/skills/") or not 0 < size <= 8 << 20:
            self.send_error(400)
            return
        self.server.objects[self.path] = self.rfile.read(size)
        self.send_response(200)
        self.end_headers()

    def do_GET(self):
        value = self.server.objects.get(self.path)
        if value is None:
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header("Content-Length", str(len(value)))
        self.end_headers()
        self.wfile.write(value)


class RPCSwitch(QuietHTTP):
    """Model the load balancer's upstream removal without restarting Gateway."""

    def do_POST(self):
        with contextlib.closing(http.client.HTTPConnection(LOOPBACK, self.server.target, timeout=5)) as conn:
            conn.request(
                "POST",
                self.path,
                self.rfile.read(int(self.headers["Content-Length"])),
                {"Content-Type": "application/json", "Authorization": self.headers.get("Authorization", "")},
            )
            reply = conn.getresponse()
            data = reply.read()
            self.send_response(reply.status)
            self.send_header("Content-Type", reply.getheader("Content-Type", "application/json"))
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)


class Model(QuietHTTP):
    def frame(self, delta, finish=None):
        data = {"choices": [{"index": 0, "delta": delta, "finish_reason": finish}]}
        self.wfile.write(("data: " + json.dumps(data) + "\n\n").encode())
        self.wfile.flush()

    def do_POST(self):
        q = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        model = q["model"]
        outputs = [m["content"] for m in q["messages"] if m["role"] == "tool"]
        state = self.server
        state.calls.append((model, outputs))
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        try:
            if model == "node-a" and bool(outputs) == (state.scenario == "crash"):
                if outputs:
                    self.frame({"content": "unfinished text"})
                state.at_a.set()
                if not state.release_a.wait(20) or state.scenario == "crash":
                    return
            if model == "node-b":
                state.at_b.set()
                if not state.release_b.wait(20):
                    return
            if outputs:
                self.frame({"content": "successful recovery"}, "stop")
            else:
                self.frame(
                    {
                        "tool_calls": [
                            {
                                "index": 0,
                                "id": "clock-1",
                                "type": "function",
                                "function": {"name": "current_time", "arguments": "{}"},
                            }
                        ]
                    },
                    "tool_calls",
                )
            self.wfile.write(b"data: [DONE]\n\n")
        except (BrokenPipeError, ConnectionResetError):
            pass


def start(stack, work, role, label, cfg, env, *, discard_logs=False):
    if role in {"runtime", "scheduler"}:
        env = {**env, "LAMP_ENVELOPE_KEYS": FIXTURE_ENVELOPE}
    config = work / (label + ".json")
    config.write_text(json.dumps(cfg))
    log = subprocess.DEVNULL if discard_logs else stack.enter_context((work / (label + ".log")).open("w+"))
    proc = subprocess.Popen(
        [str(work / ("lamp-" + role)), "--config", str(config)], cwd=ROOT, env=env, stdout=log, stderr=log
    )

    def close():
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(5)

    stack.callback(close)

    def ready():
        if proc.poll() is not None:
            if discard_logs:
                raise RuntimeError(f"{label} failed to start (exit {proc.returncode})")
            log.seek(0)
            raise RuntimeError(f"{label} failed to start: " + log.read()[-1800:])
        address = cfg["scheduler"]["listen"] if role == "scheduler" else cfg["listen"]
        return status("http://" + address + "/readyz") == 200

    until(ready, "readiness of " + label)
    return proc


def sse(url, token, after, stop):
    ids, events = [], []
    with request(url + "?after_seq=0", token=token, headers={"Last-Event-ID": str(after)}) as res:
        check(res.headers.get_content_type() == "text/event-stream", "expected SSE")
        for raw in res:
            if raw.startswith(b"id:"):
                seq = int(raw[3:])
            if raw.startswith(b"data:"):
                event = json.loads(raw[5:])
                check(seq == after + len(ids) + 1 == event["seq_no"], "SSE gap/duplicate at " + str(seq))
                ids.append(seq)
                events.append(event)
                if seq == stop:
                    return events
    raise AssertionError("SSE ended early")


def cluster(stack, work, dsn, mode, model, configure=None, *, discard_logs=False):
    a, b, edge = free_ports(3)
    objects = stack.enter_context(listen(SkillObjects, objects={}))
    switch = stack.enter_context(listen(RPCSwitch, target=a))
    tickets = {key: secrets.token_hex(32) for key in ["owner", "other"]}
    clean = {k: v for k, v in os.environ.items() if not k.startswith("LAMP_")}
    common = {
        **clean,
        "LAMP_IDENTITY_JWKS_FILE": str(work / "keys/jwks.json"),
        "LAMP_VALKEY_URL": "redis://" + os.environ["LAMP_TEST_VALKEY_ADDR"] + "/0",
        "LAMP_FAKE_S3_ACCESS": "fixture",
        "LAMP_FAKE_S3_SECRET": "unused-fixture",
    }

    def launch(role, label, port):
        env = {
            **common,
            **dict(
                row.split("=", 1) for row in (work / "keys" / (role + ".env")).read_text().splitlines()
            ),
        }
        if role == "runtime":
            env["LAMP_POSTGRES_DSN"] = dsn
        else:
            env["LAMP_CALL_SIGNING_KEY"] = secrets.token_hex(32)
            env.update({"LAMP_RECOVERY_" + key.upper(): value for key, value in tickets.items()})
        endpoint = base(model.server_port)
        cfg = {
            "listen": f"{LOOPBACK}:{port}",
            "storage": {"driver": "postgres"},
            "runtime_url": base(switch.server_port),
            "dispatch": {"max_workers": 1},
            "durable": {
                "lease_ttl": "3s",
                "heartbeat_interval": "300ms",
                "poll_interval": "50ms",
                "drain_step_timeout": "8s",
            },
            "object_storage": {
                "endpoint": base(objects.server_port),
                "bucket": "fixture",
                "access_key_env": "LAMP_FAKE_S3_ACCESS",
                "secret_key_env": "LAMP_FAKE_S3_SECRET",
            },
            "profiles": {"primary": {"tool_names": ["current_time"]}},
            "passwordless_bootstrap": [
                {
                    "tenant_id": mode + "-" + k,
                    "user_id": "same-subject",
                    "handle": k,
                    "token_env": "LAMP_RECOVERY_" + k.upper(),
                }
                for k in tickets
            ],
            "providers": {
                "endpoints": {
                    "chat": {
                        "protocol": "openai-chat",
                        "base_url": endpoint + "/v1",
                        "model": label,
                        "timeout": "25s",
                        "max_concurrency": 2,
                    },
                    "fixture": {
                        "protocol": "loopback",
                        "model": "fixture",
                        "timeout": "5s",
                        "max_concurrency": 1,
                    },
                },
                "routes": {
                    role: ["fixture" if role in ("dot.realtime", "memory.embedding") else "chat"]
                    for role in (
                        "dot.chat",
                        "dot.compactor",
                        "dot.realtime",
                        "subagent.worker",
                        "eval.judge",
                        "memory.embedding",
                    )
                },
            },
        }
        if configure is not None:
            configure(role, cfg, env)
        return start(stack, work, role, label, cfg, env, discard_logs=discard_logs)

    return a, b, edge, switch, tickets, launch


def scenario(work, dsn, mode):
    with contextlib.ExitStack() as stack:
        model = stack.enter_context(
            listen(
                Model,
                scenario=mode,
                calls=[],
                at_a=threading.Event(),
                at_b=threading.Event(),
                release_a=threading.Event(),
                release_b=threading.Event(),
            )
        )
        stack.callback(model.release_a.set)
        stack.callback(model.release_b.set)
        a, b, edge, switch, tickets, launch = cluster(stack, work, dsn, mode, model)
        old = launch("runtime", "node-a", a)
        launch("gateway", "edge", edge)
        front = base(edge)
        users = {
            k: call(front + "/v1/auth/passwordless", data={"handle": k, "bootstrap_token": v})["access_token"]
            for k, v in tickets.items()
        }
        token = users["owner"]
        check(
            status(base(a) + "/internal/lamp/runtime/v1/Bootstrap", data={}, token=token) == 401,
            "user token admitted to private RPC",
        )
        submitted = call(
            recovery_companion(front, token, ["current_time"]),
            data={"text": "read the clock", "idempotency_key": uuid.uuid4().hex},
            token=token,
        )
        run_path = front + "/v1/runs/" + submitted["run_id"]
        stream = front + submitted["stream_url"]
        history = front + "/v1/sessions/" + submitted["session_id"] + "/events"
        check(
            model.at_a.wait(15),
            "node A did not reach controlled model step: " + str(call(run_path, token=token)),
        )
        first = call(run_path, token=token)
        check(first["status"] == "RUNNING", "expected a leased run")
        sse(stream, token, 0, 3)
        peer = launch("runtime", "node-b", b)
        switch.target = b
        before_signal = call(run_path, token=token)
        check(
            before_signal["lease_owner"] == first["lease_owner"] and not model.at_b.is_set(),
            "live peer took ownership before the injected process signal",
        )
        start_at = time.monotonic()
        if mode == "grace":
            old.send_signal(signal.SIGTERM)
            until(lambda: status(base(a) + "/readyz") == 503, "node A draining with a live step", 2)
            model.release_a.set()
            check(old.wait(8) == 0, "graceful worker exit")
        else:
            old.kill()
            check(old.wait(3) == -signal.SIGKILL, "hard crash exit")
            model.release_a.set()
        exit_elapsed = time.monotonic() - start_at
        check(model.at_b.wait(10), "peer never resumed: " + str(call(run_path, token=token)))
        took = time.monotonic() - start_at
        second = call(run_path, token=token)
        check(
            second["lease_epoch"] == first["lease_epoch"] + 1
            and second["lease_owner"] != first["lease_owner"],
            "peer failed to acquire newer fence",
        )
        if mode == "crash":
            expiry = datetime.fromisoformat(before_signal["lease_expires_at"].replace("Z", "+00:00"))
            resumed_at = datetime.fromisoformat(second["updated_at"].replace("Z", "+00:00"))
            check(resumed_at >= expiry, "peer took over before the database lease deadline")
            check(
                second["checkpoint_step"] == first["checkpoint_step"], "hard crash replayed a committed step"
            )
        else:
            check(second["checkpoint_step"] > first["checkpoint_step"], "drained step did not commit")
        model.release_b.set()

        def finished():
            state = call(run_path, token=token)
            check(
                state["status"] not in ("FAILED", "CANCELED", "WAITING_APPROVAL"),
                "unexpected terminal state: " + str(state),
            )
            return state if state["status"] == "COMPLETED" else None

        done = until(finished, "completed run")
        with request(history, token=token) as res:
            head = int(res.headers["X-Stream-Cursor"])
            rows = json.load(res)
        check(
            [row["role"] for row in rows] == ["user", "assistant", "tool", "assistant"],
            "missing or duplicate canonical tool effects",
        )
        check(
            rows[-1]["text"] == "successful recovery"
            and sum(row.get("text") == "unfinished text" for row in rows) == 0,
            "uncommitted assistant output persisted",
        )
        events = sse(stream, token, 3, head)
        check(
            any(e["type"] == "turn.completed" for e in events)
            and all(e["run_id"] == submitted["run_id"] for e in events),
            "missing completion in replay",
        )
        states = [
            (e["data"]["status"], e["data"]["lease_epoch"], e["data"]["checkpoint_step"])
            for e in events
            if e["type"] == "run.status"
        ]
        old_epoch, new_epoch = first["lease_epoch"], second["lease_epoch"]
        handoff_step = 2 if mode == "grace" else 4
        expected_transition = [("RUNNING", old_epoch, handoff_step)]
        if mode == "grace":
            expected_transition.append(("QUEUED", old_epoch, handoff_step))
        expected_transition.append(("RUNNING", new_epoch, handoff_step))
        check(
            first["checkpoint_step"] == (1 if mode == "grace" else 4) and done["checkpoint_step"] == 5,
            "unexpected initial or final checkpoint",
        )
        check(
            any(states[i : i + len(expected_transition)] == expected_transition for i in range(len(states))),
            f"missing exact release/claim boundary: {states}",
        )
        for path, data in [(run_path, None), (history, None), (stream, None), (run_path + "/cancel", {})]:
            check(status(path, token=users["other"], data=data) == 404, "cross-tenant resource admission")
        expected = ["node-a", "node-a", "node-b"] if mode == "crash" else ["node-a", "node-b"]
        check(
            [label for label, _ in model.calls] == expected and model.calls[-1][1],
            "duplicate tool intent or lost result in peer context",
        )
        if mode == "crash":
            check(model.calls[-2][1] == model.calls[-1][1], "peer received a re-executed clock result")
        wait_start = time.monotonic()
        peer.terminate()
        check(peer.wait(3) == 0, "idle peer failed to drain")
        print(
            json.dumps(
                {
                    "scenario": mode,
                    "first_epoch": first["lease_epoch"],
                    "resumed_epoch": second["lease_epoch"],
                    "first_step": first["checkpoint_step"],
                    "resumed_step": second["checkpoint_step"],
                    "journal_handoff": expected_transition,
                    "final_step": done["checkpoint_step"],
                    "exit_seconds": round(exit_elapsed, 3),
                    "handoff_seconds": round(took, 3),
                    "idle_exit_seconds": round(time.monotonic() - wait_start, 3),
                    "replayed_range": [4, head],
                    "canonical_rows": len(rows),
                    "model_requests": expected,
                }
            ),
            flush=True,
        )


def main():
    with tempfile.TemporaryDirectory(prefix="lamp-phase4-recovery-") as tmp, database() as dsn:
        work = Path(tmp)
        subprocess.run(
            ["go", "build", "-o", str(work) + "/", "./cmd/lamp-runtime", "./cmd/lamp-gateway"],
            cwd=ROOT,
            check=True,
        )
        subprocess.run(["go", "run", "./deploy/identity", "-out", str(work / "keys")], cwd=ROOT, check=True)
        for mode in ("grace", "crash"):
            scenario(work, dsn, mode)


if __name__ == "__main__":
    main()
