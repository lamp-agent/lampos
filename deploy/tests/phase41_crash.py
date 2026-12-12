"""Kill a real leased Runtime after a tool is accepted but before its reply.

Run on Linux with the same PostgreSQL/Valkey environment as phase4_recovery.py.
MCP effects are local counters. For a real Docker command in the signed Hands
scenario, set LAMP_TEST_HANDS_DESKTOP_IMAGE and LAMP_TEST_HANDS_WORKER_IMAGE.
Without those images, computerd uses its development mock and durable receipts.
"""

import argparse
import contextlib
import hashlib
import http.client
import json
import os
import signal
import subprocess
import tempfile
import threading
import time
import uuid
from collections import Counter
from pathlib import Path

from phase4_recovery import LOOPBACK, Model, QuietHTTP, ROOT, base, call, check, cluster, database, free_ports
from phase4_recovery import listen, recovery_companion, request, sse, start, status, until


CALL_ID = "tool-call-1"
PREFIX = "mcp_local__"


class EffectServer(QuietHTTP):
    """Count every accepted request, even repeated mutations with the same key."""

    def tool_result(self, name, count):
        return {"content": [{"type": "text", "text": f"{name}-{count}"}]}

    def do_POST(self):
        msg = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        method = msg["method"]
        if method.startswith("notifications/"):
            self.send_response(202)
            self.end_headers()
            return
        if method == "initialize":
            result = {"protocolVersion": msg["params"]["protocolVersion"], "capabilities": {"tools": {}}}
        elif method == "tools/list":
            result = {
                "tools": [
                    {"name": name, "description": name, "inputSchema": {"type": "object"}}
                    for name in self.server.names
                ]
            }
        elif method == "tools/call":
            params = msg["params"]
            name = params["name"]
            key = params.get("_meta", {}).get("lamp.ai/idempotency-key")
            with self.server.lock:
                self.server.received.append((name, key))
                count = sum(seen == name for seen, _ in self.server.received)
            if name == self.server.gate and count == 1:
                self.server.accepted.set()
                if not self.server.release.wait(15):
                    return
            result = self.tool_result(name, count)
        else:
            self.send_error(400)
            return
        body = json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": result}).encode()
        try:
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass  # The deliberately killed request has no remaining client.


class TurnModel(Model):
    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        outputs = [m["content"] for m in body["messages"] if m["role"] == "tool"]
        self.server.calls.append((body["model"], outputs))
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        if not outputs:
            self.server.started.set()
            if not self.server.release.wait(15):
                return
            self.frame({"tool_calls": [{"index": 0, "type": "function", "id": CALL_ID,
                        "function": {"name": self.server.tool, "arguments": json.dumps(self.server.arguments)}}]},
                       "tool_calls")
        else:
            self.frame({"content": "completed crash fixture"}, "stop")
        self.wfile.write(b"data: [DONE]\n\n")


def expected_key(run_id, inner_index=None):
    if inner_index is None:
        data = f"{run_id}:1:{CALL_ID}"
    else:
        data = json.dumps(["lamp-code-v1", run_id, 1, CALL_ID, inner_index], separators=(",", ":"))
    return hashlib.sha256(data.encode()).hexdigest()


def at_status(path, token, target):
    def current():
        r = call(path, token=token)
        if r["status"] == target:
            return r
        check(r["status"] not in ("FAILED", "CANCELED", "COMPLETED", "WAITING_APPROVAL"), str(r))
    return until(current, target)


def submit_to_cluster(model, edge, a, tickets, launch, tool_names, **permissions):
    old = launch("runtime", "node-a", a)
    launch("gateway", "edge", edge)
    front = base(edge)
    users = {k: call(front + "/v1/auth/passwordless", data={"handle": k, "bootstrap_token": v})["access_token"]
             for k, v in tickets.items()}
    endpoint = recovery_companion(front, users["owner"], tool_names, **permissions)
    submitted = call(endpoint, token=users["owner"],
                     data={"text": "simulate local tool effect", "idempotency_key": uuid.uuid4().hex})
    check(model.started.wait(10), "runtime A never requested the initial model turn")
    first_claim = call(front + "/v1/runs/" + submitted["run_id"], token=users["owner"])
    check(first_claim["lease_epoch"] == 1 and first_claim.get("lease_owner"), str(first_claim))
    model.release.set()
    return old, first_claim["lease_owner"], users, submitted


def check_dispatch(run, original_owner):
    check(run["status"] == "RUNNING" and run["phase"] == "TOOL_DISPATCHING"
          and run["lease_epoch"] >= 1 and run.get("lease_owner") == original_owner, str(run))


def decision(interaction):
    return {"interaction_id": interaction["interaction_id"], "call_id": interaction["call_id"], "decision": "APPROVE"}


def scenario(work, dsn, mode):
    scripted = mode.startswith("code-")
    needs_approval = mode != "code-read"
    names = ["first", "second", "third", "fourth", "fifth"] if scripted else ["last"]
    gate = "third" if scripted else "last"
    # Counts expose any redundant invocation of the completed, read-only prefix.
    script = "return [" + ",".join(f"tools.{PREFIX}{name}({{}}).content[0].text" for name in names) + "]"
    with contextlib.ExitStack() as stack:
        mcp = stack.enter_context(listen(EffectServer, names=names, gate=gate, received=[], lock=threading.Lock(),
                                         accepted=threading.Event(), release=threading.Event()))
        model = stack.enter_context(listen(TurnModel, calls=[], tool="run_tool_script" if scripted else PREFIX + "last",
                                           arguments={"script": script} if scripted else {},
                                           started=threading.Event(), release=threading.Event()))
        stack.callback(model.release.set)
        stack.callback(mcp.release.set)

        def configure(role, cfg, env):
            cfg["mcp"] = [{
                "name": "local", "transport": "streamable_http", "url": base(mcp.server_port),
                "grants": [{"tenant_id": mode + "-owner", "user_id": "same-subject", "tools": names}],
                "tool_effects": {n: "EXTERNAL_MUTATION" if needs_approval and n == gate else "READ_ONLY"
                                 for n in names},
            }]
            cfg["profiles"]["primary"] = {
                "tool_names": [PREFIX + name for name in names] + (["run_tool_script"] if scripted else []),
                "code_mode_enabled": scripted,
            }

        a, b, edge, switch, tickets, launch = cluster(stack, work, dsn, mode, model, configure)
        front = base(edge)
        tool_names = [PREFIX + name for name in names] + (["run_tool_script"] if scripted else [])
        old, original_owner, users, submitted = submit_to_cluster(
            model, edge, a, tickets, launch, tool_names, mcp_servers=["local"], code_mode=scripted)
        owner = users["owner"]
        run_id = submitted["run_id"]
        run_path = front + "/v1/runs/" + run_id
        history = front + "/v1/sessions/" + submitted["session_id"] + "/events"
        hitl = front + "/v1/agent-api/runs/" + run_id + "/hitl"
        if needs_approval:
            parked = at_status(run_path, owner, "WAITING_APPROVAL")
            proposed = parked["interaction"]
            check(proposed["tool_name"] == PREFIX + gate, "waiting for the wrong proposed action")
            check(not mcp.accepted.is_set(), "external mutation executed before the first approval")
            call(hitl, data=decision(proposed), token=owner)
        if not mcp.accepted.wait(12):
            raise AssertionError("target never received the controlled call: " + str(call(run_path, token=owner)))
        # B starts only after A is blocked in the adapter, including when A
        # reacquired the lease after an initial user approval.
        launch("runtime", "node-b", b)
        switch.target = b
        first = call(run_path, token=owner)
        check_dispatch(first, original_owner)
        plan = [(name, expected_key(run_id, i if scripted else None)) for i, name in enumerate(names, 1)]
        cutoff = names.index(gate) + 1
        before_signal = plan[:cutoff]
        check(mcp.received == before_signal, f"bad pre-crash invocation sequence: {mcp.received}")
        start_at = time.monotonic()
        old.kill()
        check(old.wait(3) == -signal.SIGKILL, "worker did not die of SIGKILL")
        mcp.release.set()
        second = at_status(run_path, owner, "WAITING_APPROVAL" if needs_approval else "COMPLETED")
        elapsed = round(time.monotonic() - start_at, 3)
        check(second["lease_epoch"] == first["lease_epoch"] + 1, str(second))
        if needs_approval:
            approval = second["interaction"]
            check(approval["risk_reason"] == "uncertain_side_effect_recovery" and approval["tool_name"] == PREFIX + gate,
                  str(approval))
            check(mcp.received == before_signal and model.calls == [("node-a", [])],
                  "automatic takeover repeated an effect or the model")
            confirm = decision(approval)
            check(confirm["interaction_id"] != proposed["interaction_id"], "uncertain effect reused initial approval")
            check(status(hitl, data=confirm, token=users["other"]) == 404, "cross-tenant approval")
            stale = {**confirm, "interaction_id": "00000000-0000-4000-8000-000000000000"}
            check(status(hitl, data=stale, token=owner) == 409, "stale approval")
            call(hitl, data=confirm, token=owner)
            done = at_status(run_path, owner, "COMPLETED")
            call(hitl, data=confirm, token=owner)  # Delivery of the same approval can be retried.
        else:
            done = second
        # Only B remains alive. It retries the gated call, then executes all
        # as-yet undispatched script calls exactly once and in the saved order.
        check(mcp.received == before_signal + plan[cutoff - 1:], f"target executions: {mcp.received}")
        check([label for label, _ in model.calls] == ["node-a", "node-b"] and len(model.calls[-1][1]) == 1,
              str(model.calls))
        result = json.loads(model.calls[-1][1][0])
        if scripted:
            check(result.get("value") == ["first-1", "second-1", "third-2", "fourth-1", "fifth-1"], str(result))
        else:
            check(result["content"][0]["text"] == "last-2", str(result))
        with request(history, token=owner) as reply:
            rows = json.load(reply)
            head = int(reply.headers["X-Stream-Cursor"])
        check([r["role"] for r in rows] == ["user", "assistant", "tool", "assistant"], str(rows))
        events = sse(front + submitted["stream_url"], owner, 0, head)
        decisions = [e["data"] for e in events if e["type"] == "agent.interaction.resolved"]
        expected = [proposed["interaction_id"], approval["interaction_id"]] if needs_approval else []
        check([d["interaction_id"] for d in decisions] == expected and
              all(d["decision"] == "APPROVE" for d in decisions), "approval receipts do not match the two attempts")
        check(any(e["type"] == "run.status" and e["data"].get("phase") == "MODEL_TURN_SAVED" for e in events),
              "missing persisted model turn")
        print(json.dumps({"scenario": mode, "kill_signal": "SIGKILL", "first_phase": first["phase"],
                          "epochs": [first["lease_epoch"], second["lease_epoch"], done["lease_epoch"]],
                          "takeover_state": second["status"], "takeover_seconds": elapsed,
                          "model_requests": [label for label, _ in model.calls],
                          "wire_calls": mcp.received, "target_counts": dict(Counter(n for n, _ in mcp.received)),
                          "canonical_rows": len(rows), "approval_receipts": len(decisions)}), flush=True)


class HandsProxy(QuietHTTP):
    """Forward signed RPCs unchanged, withholding just the first real receipt."""

    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        with contextlib.closing(http.client.HTTPConnection(LOOPBACK, self.server.target, timeout=15)) as conn:
            conn.request("POST", self.path, body, dict(self.headers))
            reply = conn.getresponse()
            payload = reply.read()
        if reply.status == 200 and self.path == "/v1/hands/jobs/attach-or-start":
            key = json.loads(body)["idempotency_key"]
            receipt = json.loads(payload)
            self.server.receipts.append((key, receipt["job_id"], receipt["status"]))
            if len(self.server.receipts) == 1:
                self.server.accepted.set()
                if not self.server.release.wait(40):
                    return
        try:
            self.send_response(reply.status)
            self.send_header("Content-Type", reply.getheader("Content-Type", "application/json"))
            self.end_headers()
            self.wfile.write(payload)
        except (BrokenPipeError, ConnectionResetError):
            pass


def start_computerd(stack, work, target, runtime_port, host, driver, images):
    logs = stack.enter_context((work / "computerd.log").open("w+"))
    env = {k: v for k, v in os.environ.items() if not k.startswith("LAMP_")}
    env.update(row.split("=", 1) for row in (work / "keys/computerd.env").read_text().splitlines())
    env.update(LAMP_IDENTITY_JWKS_FILE=str(work / "keys/jwks.json"), LAMP_HANDS_LOCK_DIR=str(work))
    args = [str(work / "lamp-computerd"), "-listen", f"{LOOPBACK}:{target}", "-driver", driver, "-host-id", host,
            "-runtime-url", base(runtime_port), "-job-dir", str(work / "jobs"), "-workers", "1"]
    if driver == "docker":
        args += ["-worker-image", images[0], "-desktop-image", images[1]]
    proc = subprocess.Popen(args, cwd=ROOT, env=env, stdout=logs, stderr=logs)

    def close():
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(8)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(3)
    stack.callback(close)

    def ready():
        if proc.poll() is not None:
            logs.seek(0)
            raise RuntimeError("computerd startup: " + logs.read()[-1500:])
        return status(base(target) + "/healthz") == 200
    until(ready, "signed computerd readiness")


def hands_scenario(work, dsn):
    images = [os.getenv("LAMP_TEST_HANDS_WORKER_IMAGE"), os.getenv("LAMP_TEST_HANDS_DESKTOP_IMAGE")]
    check(all(images) or not any(images), "set both Docker image names or neither")
    driver = "docker" if all(images) else "mock"
    host = "crash-" + uuid.uuid4().hex
    label = "label=ai.lamp.hands.host=" + host

    def docker(*args):
        return subprocess.check_output(["docker", *args], text=True).strip()

    def cleanup_docker():
        for command, resources in [(("rm", "-f"), ("ps", "-aq")),
                                   (("volume", "rm"), ("volume", "ls", "-q"))]:
            ids = docker(*resources, "--filter", label).splitlines()
            if ids:
                docker(*command, *ids)

    command = {"command": "sh", "args": ["-c", "echo hit >> phase41-count && wc -l < phase41-count"]}
    with contextlib.ExitStack() as stack:
        if driver == "docker":
            stack.callback(cleanup_docker)
        model = stack.enter_context(listen(TurnModel, tool="computer_exec", arguments=command, calls=[],
                                           started=threading.Event(), release=threading.Event()))
        stack.callback(model.release.set)
        target, pulse = free_ports(2)
        scheduler_env = {k: v for k, v in os.environ.items() if not k.startswith("LAMP_")}
        scheduler_env.update(LAMP_POSTGRES_DSN=dsn,
                             LAMP_VALKEY_URL="redis://" + os.environ["LAMP_TEST_VALKEY_ADDR"] + "/0",
                             LAMP_IDENTITY_JWKS_FILE=str(work / "keys/jwks.json"))
        start(stack, work, "scheduler", "hands-pulse",
              {"scheduler": {"listen": f"{LOOPBACK}:{pulse}", "poll_interval": "50ms"}}, scheduler_env)
        proxy = stack.enter_context(listen(HandsProxy, target=target, receipts=[],
                                           accepted=threading.Event(), release=threading.Event()))
        stack.callback(proxy.release.set)

        def configure(role, cfg, env):
            cfg["hands"] = {"url": base(proxy.server_port)}
            cfg["scheduler_url"] = base(pulse)
            cfg["profiles"]["primary"] = {"tool_names": ["computer_exec"], "computer_access": True}

        a, b, edge, switch, tickets, launch = cluster(stack, work, dsn, "hands", model, configure)
        start_computerd(stack, work, target, switch.server_port, host, driver, images)
        old, original_owner, users, submitted = submit_to_cluster(
            model, edge, a, tickets, launch, ["computer_exec"], computer=True)
        run_id = submitted["run_id"]
        run_path = base(edge) + "/v1/runs/" + run_id
        if not proxy.accepted.wait(12):
            raise AssertionError("no signed Hands receipt: " + str(call(run_path, token=users["owner"])))
        key, job, state = proxy.receipts[0]
        check(key == expected_key(run_id) and state == "RUNNING", str(proxy.receipts))
        first = call(run_path, token=users["owner"])
        check_dispatch(first, original_owner)
        # Receipt must already exist in a different process before A dies.
        records = list((work / "jobs").glob("*/*/*.json"))
        check(len(records) == 1 and records[0].stem == job, "missing or duplicate job record")
        launch("runtime", "node-b", b)
        switch.target = b
        old.kill()
        check(old.wait(3) == -signal.SIGKILL, "worker did not die of SIGKILL")
        proxy.release.set()
        done = at_status(run_path, users["owner"], "COMPLETED")
        check(done["lease_epoch"] >= first["lease_epoch"] + 1 and len(proxy.receipts) == 2, str(proxy.receipts))
        check(all((k, j) == (key, job) for k, j, _ in proxy.receipts), str(proxy.receipts))
        check([label for label, _ in model.calls] == ["node-a", "node-b"] and len(model.calls[-1][1]) == 1,
              str(model.calls))
        result = json.loads(model.calls[-1][1][0])
        check(result.get("exit_code") == 0, str(result))
        final_receipt = json.loads(records[0].read_text())["receipt"]
        check(final_receipt["status"] == "SUCCEEDED" and final_receipt["result"] == result, str(final_receipt))
        effects = None
        if driver == "docker":
            desktops = docker("ps", "-q", "--filter", label, "--filter", "label=ai.lamp.hands.lane=personal_computer").splitlines()
            check(len(desktops) == 1, "missing owner-scoped desktop")
            counter = f"/home/lamp/workspace/sessions/{submitted['session_id']}/phase41-count"
            effects = docker("exec", desktops[0], "cat", counter).splitlines()
            check(effects == ["hit"] and result["stdout"].strip() == "1", str(effects))
        else:
            check(result["stdout"] == "mock\n", "unexpected mock command receipt")
        print(json.dumps({"scenario": "hands", "backend": driver, "kill_signal": "SIGKILL",
                          "epochs": [first["lease_epoch"], done["lease_epoch"]], "attach_receipts": proxy.receipts,
                          "command_effect_count": len(effects) if effects is not None else None,
                          "job_records": 1, "model_requests": [label for label, _ in model.calls]}), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    scenarios = ("external", "code-read", "code-external", "hands")
    parser.add_argument("--scenario", choices=scenarios,
                        action="append", help="run only this scenario (repeatable)")
    options = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="lamp-phase41-crash-") as tmp, database() as dsn:
        work = Path(tmp)
        subprocess.run(["go", "build", "-o", str(work) + "/", "./cmd/lamp-runtime", "./cmd/lamp-gateway",
                        "./cmd/lamp-scheduler", "./cmd/lamp-computerd"],
                       cwd=ROOT, check=True)
        subprocess.run(["go", "run", "./deploy/identity", "-out", str(work / "keys")], cwd=ROOT, check=True)
        for mode in options.scenario or scenarios:
            if mode == "hands":
                hands_scenario(work, dsn)
            else:
                scenario(work, dsn, mode)


if __name__ == "__main__":
    main()
