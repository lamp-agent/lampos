"""Exercise three independently running services with a real SQL/Valkey backend.

Requires the same fixture environment as phase4_recovery.py. All model and
business RPC requests terminate on local test servers owned by this process.
"""

import contextlib
import json
import os
import queue
import subprocess
import tempfile
import threading
from pathlib import Path

from phase4_recovery import (
    ROOT, Model, QuietHTTP, base, call, check, cluster, database,
    free_ports, listen, request, status, until,
)


class InteractiveModel(Model):
    def do_POST(self):
        turn = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        messages = turn["messages"]
        with self.server.lock:
            self.server.turns.append(messages)
            index = len(self.server.turns)
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        if index == 1:
            self.server.started.set()
            if not self.server.release.wait(25):
                return
            question = {
                "question": "Which audience?",
                "options": [{"id": "dev", "label": "Developers", "description": "API readers"}],
                "allow_multiple": False, "allow_freeform": False,
            }
            self.frame({"tool_calls": [{
                "index": 0, "type": "function", "id": "audience",
                "function": {"name": "ask_user", "arguments": json.dumps(question)},
            }]}, "tool_calls")
        elif index == 2:
            parts = ["Before card. ", "<la", "mp-card type=\"entity-detail\" ",
                     "ref=\"entity_1\"/>", " After card."]
            for part in parts:
                self.frame({"content": part})
            self.frame({}, "stop")
        elif index == 5:
            self.wfile.flush()
            self.server.cancel_started.set()
            self.connection.settimeout(12)
            if self.connection.recv(1) == b"":
                self.server.disconnected.set()
            return
        else:
            self.frame({"content": "Follow-up completed."}, "stop")
        self.wfile.write(b"data: [DONE]\n\n")


class EntityRPC(QuietHTTP):
    def do_POST(self):
        self.server.calls.append({
            "path": self.path,
            "body": json.loads(self.rfile.read(int(self.headers["Content-Length"]))),
            "has_caller_credential": bool(self.headers.get("Authorization")),
        })
        self.server.started.set()
        if not self.server.release.wait(25):
            return
        data = json.dumps({"title": "Verified entity", "description": "Fixture",
                           "fields": [{"label": "Status", "value": "Active"}]}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def start_app(stack, work, gateway, port, rpc, *, telemetry_exporter=None, lumi=None):
    server = base(port)
    addr = f"127.0.0.1:{port}"
    log = stack.enter_context((work / "app.log").open("w+"))
    env = {**os.environ, "LAMP_APP_ENTITY_RPC_URL": base(rpc.server_port) + "/entity"}
    if lumi:
        env.update(LAMP_APP_LUMI_TENANT_ID=lumi[0], LAMP_APP_LUMI_CREATOR_ID=lumi[1], LAMP_APP_LUMI_AGENT_ID=lumi[2])
    if telemetry_exporter is not None:
        env["LAMP_TELEMETRY_EXPORTER"] = telemetry_exporter
    proc = subprocess.Popen([str(work / "lamp-app"), "--listen", addr, "--gateway", gateway,
                             "--view-dir", str(work / "views")], cwd=ROOT, env=env,
                            stdout=log, stderr=log)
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
            log.seek(0)
            raise AssertionError("lamp-app startup failed: " + log.read()[-1000:])
        return status(server + "/readyz") == 200
    until(ready, "lamp-app readiness")
    return server + "/bff/v1", proc


def stream_events(url, token, ready, seen):
    try:
        with request(url, token=token, timeout=45) as res:
            ready.set()
            for line in res:
                if line.startswith(b"data:"):
                    seen.put(json.loads(line[5:]))
    except Exception as exc:
        seen.put(exc)


def scenario(work, dsn):
    with contextlib.ExitStack() as stack:
        model = stack.enter_context(listen(InteractiveModel, lock=threading.Lock(), turns=[],
                                           started=threading.Event(), release=threading.Event(),
                                           cancel_started=threading.Event(), disconnected=threading.Event()))
        rpc = stack.enter_context(listen(EntityRPC, calls=[], started=threading.Event(), release=threading.Event()))
        stack.callback(model.release.set)
        stack.callback(rpc.release.set)
        a, _, edge, _, tickets, launch = cluster(stack, work, dsn, "phase11", model)
        launch("runtime", "runtime-a", a)
        launch("gateway", "gateway", edge)
        front, proc = start_app(stack, work, base(edge), free_ports(1)[0], rpc)
        users = {k: call(front + "/auth/passwordless", data={"handle": k, "bootstrap_token": v})["access_token"]
                 for k, v in tickets.items()}
        owner = users["owner"]
        primary = call(front + "/me", token=owner)["primary_session"]["id"]
        session = front + "/sessions/" + primary
        events = queue.Queue()
        ready = threading.Event()
        threading.Thread(target=stream_events, args=(session + "/stream", owner, ready, events), daemon=True).start()
        check(ready.wait(8), "C-end stream did not open")
        submitted = call(session + "/messages", data={"text": "Draft a report."}, token=owner,
                         headers={"Idempotency-Key": "first"})
        runid = submitted["run_id"]
        runurl = front + "/runs/" + runid
        check(model.started.wait(8), "model did not receive first request")
        queued = call(session + "/queue", data={"text": "Queue marker."}, token=owner,
                      headers={"Idempotency-Key": "queued"})
        check(len(call(session + "/queue", token=owner)) == 1, "expected one queued item")
        call(session + "/steer", data={"text": "Steering marker."}, token=owner,
             headers={"Idempotency-Key": "steer"})
        model.release.set()
        def parked():
            r = call(runurl, token=owner)
            check(r["status"] not in ("FAILED","COMPLETED","CANCELED"), "unexpected terminal state: "+r["status"])
            return r if r["status"] == "WAITING_USER_INPUT" else None
        interaction = until(parked, "parked ask_user")["interaction"]
        answer = {"interaction_id": interaction["interaction_id"], "call_id": interaction["call_id"],
                  "option_ids": ["dev"]}
        check(status(runurl + "/respond", data=answer, token=users["other"]) in (403,404), "foreign answer accepted")
        call(runurl + "/respond", data=answer, token=owner)
        timeline = []
        while True:
            item = events.get(timeout=25)
            if isinstance(item, Exception):
                raise item
            timeline.append(item)
            if item["type"] == "ui.text.delta" and "After card." in json.dumps(item["data"]):
                break
        check(rpc.started.wait(3) and not rpc.release.is_set(), "text blocked behind the entity RPC")
        check(not any("<lamp-" in json.dumps(e["data"]) for e in timeline if e["type"]=="ui.text.delta"),
              "raw tag leaked to the client")
        skeleton = next(e for e in timeline if e["type"]=="ui.slot.skeleton")
        rpc.release.set()
        while True:
            item = events.get(timeout=15)
            if isinstance(item, Exception):
                raise item
            if item["type"]=="ui.slot.ready" and item["data"]["slot_id"]==skeleton["data"]["slot_id"]:
                check(item["data"]["props"]["title"] == "Verified entity", "business RPC result lost")
                break
        until(lambda: call(front + "/runs/" + queued["run_id"], token=owner)["status"] == "COMPLETED",
              "dequeued follow-up run")
        turns = model.turns
        check(len(turns)==3, "expected three model steps")
        check(any(m["role"] == "user" and "<lamp-card" in json.dumps(m["content"]) for m in turns[0]),
              "business presentation instructions did not reach the model")
        check("Steering marker." in json.dumps(turns[1]) and
              any(m["role"]=="tool" and "dev" in json.dumps(m) for m in turns[1]),
              "next inference did not see the answer and steer")
        check("Queue marker." in json.dumps(turns[2]), "queued prompt was lost")
        check(len(rpc.calls)==1 and rpc.calls[0]["body"]["ref"]=="entity_1" and
              not rpc.calls[0]["has_caller_credential"], "incorrect business enrichment request")
        view = call(session + "/view", token=owner)
        check(any(e["type"]=="ui.slot.ready" for e in view["events"]), "missing hydrated snapshot")
        check(status(session + "/view", token=users["other"]) in (403,404), "foreign ViewModel became visible")
        # Restart only the business service using the same durable projection.
        proc.terminate()
        proc.wait(5)
        resumed, _ = start_app(stack, work, base(edge), free_ports(1)[0], rpc)
        reopened = call(resumed + "/sessions/" + primary + "/view", token=owner)
        check(reopened["events"][:len(view["events"])]==view["events"] and len(rpc.calls)==1,
              "restart changed existing view events or repeated business RPC")
        snapshot = call(resumed + "/sessions/" + primary + "/snapshot?after_seq=0", token=owner)
        saved_cards = [e for e in snapshot["events"] if e["type"] == "ui.slot.ready"]
        check(snapshot["after_seq"] == 0 and snapshot["cursor"] >= view["cursor"] and
              len(saved_cards) == 1 and saved_cards[0]["data"]["slot_id"] == skeleton["data"]["slot_id"] and
              saved_cards[0]["data"]["props"]["title"] == "Verified entity" and len(rpc.calls) == 1,
              "the compact reload lost the hydrated card or repeated the RPC")
        neutral = base(edge) + "/v1/agent-api"
        unformatted = call(neutral + "/sessions/" + primary + "/messages", data={"text": "Neutral client."},
                           token=owner, headers={"Idempotency-Key": "neutral"})
        until(lambda: call(neutral + "/runs/" + unformatted["run_id"], token=owner)["status"] == "COMPLETED",
              "independent neutral client")
        check(not any(m["role"] in ("user", "system") and "<lamp-card" in json.dumps(m["content"])
                      for m in model.turns[-1]),
              "presentation directives persisted into an unrelated client request")
        resumed_session = resumed + "/sessions/" + primary
        active = call(resumed_session + "/messages", data={"text": "Wait for cancellation."}, token=owner,
                      headers={"Idempotency-Key": "cancel-active"})
        check(model.cancel_started.wait(8), "active run never reached the provider")
        pending = call(resumed_session + "/queue", data={"text": "Clear this pending turn."}, token=owner,
                       headers={"Idempotency-Key": "cancel-pending"})
        cancel = resumed + "/runs/" + active["run_id"] + "/cancel?clear_queue=true"
        check(status(cancel, data={}, token=users["other"]) in (403, 404), "foreign cancel accepted")
        call(cancel, data={}, token=owner)
        check(model.disconnected.wait(8), "runtime kept its provider request open after cancellation")
        for item in (active, pending):
            current = call(resumed + "/runs/" + item["run_id"], token=owner)
            check(current["status"] == "CANCELED", "run survived cancel and queue clear")
        check(not call(resumed_session + "/queue", token=owner), "queue remained populated after clear")
        print(json.dumps({"processes": ["lamp-app", "lamp-gateway", "lamp-runtime"], "model_steps": len(turns),
                          "ask_user":"answered","steer":"seen by next step","queue":"dispatched",
                          "card":"hydrated after subsequent text","business_rpc_calls":len(rpc.calls),
                          "cancel":"provider connection closed, pending queue cleared",
                          "view_reload":"journal and compact snapshot passed","cross_tenant":"denied"}))


def main():
    with tempfile.TemporaryDirectory(prefix="lamp-phase11-split-") as directory, database() as dsn:
        work = Path(directory)
        subprocess.run(["go", "build", "-o", directory + "/", "./cmd/lamp-app", "./cmd/lamp-gateway",
                        "./cmd/lamp-runtime"], cwd=ROOT, check=True)
        subprocess.run(["go", "run", "./deploy/identity", "-out", str(work / "keys")], cwd=ROOT, check=True)
        scenario(work, dsn)


if __name__ == "__main__":
    main()

