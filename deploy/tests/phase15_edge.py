"""Exercise agent reads and owner-confirmed local rewind through three standalone processes."""

import contextlib
import json
import os
from pathlib import Path
import queue
import re
import secrets
import subprocess
import tempfile
import urllib.error
import urllib.request

from phase4_recovery import HTTP, ROOT, Model, base, call, check, cluster, database, listen, until


class EdgeModel(Model):
    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        last = body["messages"][-1]
        if last["role"] == "tool":
            self.server.receipts.put(last["content"])
            self.frame({"content": "Read complete."}, "stop")
        else:
            self.frame({"tool_calls": [{"index": 0, "id": "read-fixture", "type": "function",
                        "function": {"name": "edge_read_file", "arguments": '{"path":"nonce.txt"}'}}]}, "tool_calls")
        self.wfile.write(b"data: [DONE]\n\n")


def device_read_receipt(text):
    match = re.fullmatch(
        r'<lamp_untrusted_data_([0-9a-f]{32}) source="edge_read_file">\n(.*)\n</lamp_untrusted_data_\1>',
        text, re.S)
    check(match is not None, "device read reached the model without its source boundary")
    return json.loads(match.group(2))


def change(url, token, method, body=None):
    req = urllib.request.Request(url, method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"})
    with HTTP.open(req, timeout=5) as response:
        raw = response.read()
        return json.loads(raw) if raw else None


def stop(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)


def paired_workspace(stack, work, front, owner, workspace):
    edge = front + "/v1/agent-api/edge"
    def cli(label, args):
        output = work / (label + ".log")
        log = stack.enter_context(output.open("w"))
        env = {"PATH": os.defpath, "XDG_CONFIG_HOME": str(work / "edge-state"), "HOME": str(work)}
        proc = subprocess.Popen([str(work / "lamp-edge"), *args, "--insecure-loopback"],
                                cwd=work, env=env, stdout=log, stderr=log)
        stack.callback(stop, proc)
        return proc, output

    login, output = cli("login", ["login", "--gateway", front, "--device-name", "Acceptance device"])

    def short_code():
        check(login.poll() is None, "edge login exited before pairing")
        match = re.search(r"approve code ([A-Za-z0-9-]+)\.", output.read_text())
        return match.group(1) if match else None

    code = until(short_code, "CLI pairing code")
    info = call(edge + "/pair/lookup", token=owner, data={"user_code": code})
    check(info["device_name"] == "Acceptance device", "wrong device in the approval prompt")
    change(edge + "/pair/approve", owner, "POST", {"user_code": code, "key_fingerprint": info["key_fingerprint"]})
    check(login.wait(timeout=25) == 0, "edge login failed after approval")
    state = work / "edge-state/lamp-edge/pairing.json"
    check(state.is_file() and state.stat().st_mode & 0o077 == 0, "device state is not private")

    def online():
        matches = [d for d in call(edge + "/devices", token=owner)["items"]
                   if d["device_name"] == "Acceptance device" and d["online"]]
        if len(matches) == 1:
            mounted = [m for m in matches[0]["mounts"] if m["alias"] == "fixture" and m["online"]]
            if len(mounted) == 1:
                return {"target_edge_device_id": matches[0]["device_id"], "target_mount_id": mounted[0]["mount_id"]}

    args = ["up", "--workspace", str(workspace), "--alias", "fixture", "--exec-policy", "read_only"]

    def connect(label):
        up, _ = cli(label, args)

        def connected():
            check(up.poll() is None, "edge CLI exited before its workspace became available")
            return online()

        return up, until(connected, "online, privately mounted workspace", 20)

    return cli, online, connect


def scenario(work, dsn):
    workspace = work / "shared"
    workspace.mkdir()
    source = workspace / "nonce.txt"
    source.write_text(secrets.token_hex(24))
    original = source.read_text()
    git_dir = workspace / ".git"
    git_dir.mkdir()
    git_config = git_dir / "config"
    git_config.write_text("original fixture")
    with contextlib.ExitStack() as stack:
        model = stack.enter_context(listen(EdgeModel, receipts=queue.Queue()))

        def configure(role, cfg, env):
            cfg["edge"] = {"enabled": True, "gateways": {"edge-test": base(gateway)},
                           "reconnect_grace": "15s"}
            if role == "gateway":
                cfg["edge"]["gateway_id"] = "edge-test"
                env["LAMP_POSTGRES_DSN"] = dsn
            cfg["profiles"]["primary"]["tool_names"] = ["edge_read_file"]
            cfg["durable"].update(lease_ttl="120s", heartbeat_interval="4s")

        runtime, _, gateway, _, tickets, launch = cluster(stack, work, dsn, "edge-test", model, configure)
        launch("runtime", "runtime", runtime)
        launch("gateway", "gateway", gateway)
        front = base(gateway)
        control = front + "/v1/agent-api"
        edge = control + "/edge"
        users = {key: call(front + "/v1/auth/passwordless",
            data={"handle": key, "bootstrap_token": ticket})["access_token"] for key, ticket in tickets.items()}
        owner, other = users["owner"], users["other"]
        for token in users.values():
            call(front + "/v1/me/bootstrap", token=token, data={})

        cli, online, connect = paired_workspace(stack, work, front, owner, workspace)
        up, target = connect("up")
        check(call(edge + "/devices", token=other)["items"] == [], "device leaked to another tenant")
        agent = "edge-reader"
        call(front + "/v1/agents", token=owner, data={"agent_id": agent, "archetype": "COMPANION",
             "visibility": "PRIVATE", "version": {"system_prompt": "Read the selected workspace fixture.",
             "sandbox_policy": "CLIENT_EDGE", "tool_policy": {"allowed_tools": ["edge_read_file"],
             "always_loaded_tools": ["edge_read_file"]}}})
        agent_url = front + "/v1/agents/" + agent
        session = call(agent_url + "/sessions", token=owner, data={})["id"]
        selection = control + "/sessions/" + session + "/edge-mount"
        change(selection, owner, "PUT", target)
        try:
            change(selection, other, "PUT", target)
        except urllib.error.HTTPError as e:
            check(e.code in (403, 404), "unexpected cross-tenant status")
        else:
            raise AssertionError("another tenant edited the workspace binding")

        def read():
            receipt = call(agent_url + "/messages", token=owner,
                           data={"text": "Read nonce.txt", "idempotency_key": secrets.token_hex(16)})
            run_url = front + "/v1/runs/" + receipt["run_id"]

            def finished():
                run = call(run_url, token=owner)
                check(run["status"] not in ("FAILED", "CANCELED", "WAITING_APPROVAL"),
                      "edge read failed with " + run["status"] + " " + run.get("last_error", ""))
                return run["status"] == "COMPLETED"

            until(finished, "durable edge read", 30)
            result = device_read_receipt(model.receipts.get(timeout=5))
            check(result["text"] == source.read_text() and not result["truncated"], "incorrect edge file receipt")

        read()
        stop(up)
        until(lambda: not online(), "disconnected edge device", 20)
        local_args = ["--workspace", str(workspace), "--alias", "fixture", "--session", session]
        capture, log = cli("local-checkpoint", ["checkpoint", *local_args, "--request", "first-save"])
        check(capture.wait(timeout=30) == 0, "local CLI checkpoint failed: " + log.read_text())
        saved = re.search(r"Published checkpoint ([a-f0-9-]+) at conversation position ([0-9]+)", log.read_text())
        check(saved, "local CLI did not publish its manifest receipt")
        checkpoint, seq = saved[1], int(saved[2])
        source.write_text(secrets.token_hex(24))
        git_config.write_text("changed outside snapshot")
        up, reconnected = connect("reconnected")
        check(reconnected == target, "reconnect changed the device or mount")
        read()
        room = control + "/sessions/" + session
        request = {"operation_id": "local-confirm", "mode": "BOTH", "target_seq_no": seq,
                   "checkpoint_id": checkpoint}
        pending = call(room + "/rewind", token=owner, data=request)
        check(pending["stage"] == "PENDING" and source.read_text() != original,
              "remote rewind bypassed local approval")
        stop(up)
        until(lambda: not online(), "device stopped before local restoration", 20)
        restore, log = cli("local-restore", ["restore", *local_args, "--request", request["operation_id"]])
        check(restore.wait(timeout=30) == 0, "local CLI safety capture failed: " + log.read_text())
        review_text = log.read_text()
        approval = re.search(r"--approve-sha256 ([a-f0-9]{64})", review_text)
        check(approval, "local CLI restore did not emit an approval hash: " + review_text)
        safety = call(room + "/timeline-operations/" + request["operation_id"], token=owner)
        check(safety["stage"] == "SAFETY_SAVED" and safety["safety_checkpoint_id"] != checkpoint,
              "local restore did not save a distinct safety checkpoint")
        apply_restore, apply_log = cli("local-restore-apply", [
            "restore", *local_args, "--request", request["operation_id"], "--approve-sha256", approval[1],
        ])
        check(apply_restore.wait(timeout=30) == 0, "local CLI restore apply failed: " + apply_log.read_text())
        complete = call(room + "/timeline-operations/" + request["operation_id"], token=owner)
        check(complete["stage"] == "COMPLETED" and complete["safety_checkpoint_id"] != checkpoint and
              complete["checkpoint"]["id"] == checkpoint, "rewind did not retain a distinct safety receipt")
        check(source.read_text() == original and git_config.read_text() == "changed outside snapshot",
              "workspace content or excluded Git metadata differs after restore")
        connect("post-restore")
        change(edge + "/devices/" + target["target_edge_device_id"], owner, "DELETE")
        until(lambda: not online(), "revoked device stopped serving", 20)
        print(json.dumps({"processes": ["lamp-edge", "lamp-gateway", "lamp-runtime"],
              "pairing": "device code and key fingerprint confirmed", "foreign_owner_binding": "denied",
              "file_reads": 2, "reconnected_same_mount": True, "revoked_offline": True,
              "local_cli_rewind": "completed", "safety_checkpoint": True, "git_preserved": True}))


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="lamp-edge-e2e-") as directory, database() as dsn:
        work = Path(directory)
        subprocess.run(["go", "build", "-o", directory + "/", "./cmd/lamp-edge", "./cmd/lamp-gateway",
                        "./cmd/lamp-runtime"], cwd=ROOT, check=True)
        subprocess.run(["go", "run", "./deploy/identity", "-out", str(work / "keys")], cwd=ROOT, check=True)
        scenario(work, dsn)
