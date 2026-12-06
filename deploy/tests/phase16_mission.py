"""Exercise three concurrent durable runs through one authenticated Mission Control stream."""

import contextlib
import json
import queue
import subprocess
import tempfile
import threading
import time
from pathlib import Path

from phase4_recovery import ROOT, Model, base, call, check, cluster, database, listen, request, status


class MissionModel(Model):
    def do_POST(self):
        messages = json.loads(self.rfile.read(int(self.headers["Content-Length"])))["messages"]
        text = json.dumps([m["content"] for m in messages if m["role"] == "user"])
        kind = next(k for k in ["plan", "approve", "answer"] if "mission-" + k in text)
        tool_result = any(m["role"] == "tool" for m in messages)
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        if tool_result:
            if kind == "plan" and not self.server.release.wait(100):
                return
            self.frame({"content": "Finished mission-" + kind}, "stop")
        else:
            tools = {
                "plan": ("plan_write", {"expected_revision": 0, "goal": "Check the sample plan",
                    "items": [{"item_id": "one", "title": "Observe", "status": "completed"},
                              {"item_id": "two", "title": "Conclude", "status": "in_progress"}]}),
                "approve": ("current_time", {}),
                "answer": ("ask_user", {"question": "Ready?", "options": [{"id": "yes", "label": "Yes"}],
                                        "allow_freeform": False, "allow_multiple": False}),
            }
            name, args = tools[kind]
            self.frame({"tool_calls": [{"index": 0, "type": "function", "id": "fixture-" + kind,
                        "function": {"name": name, "arguments": json.dumps(args)}}]}, "tool_calls")
        self.wfile.write(b"data: [DONE]\n\n")


def follow(url, token, events):
    try:
        with request(url, token=token, timeout=100) as stream:
            check(stream.headers.get_content_type() == "text/event-stream", "invalid SSE content type")
            for line in stream:
                if line.startswith(b"id:"):
                    cursor = line[3:].strip().decode()
                if line.startswith(b"data:"):
                    snapshot = json.loads(line[5:])
                    check(snapshot["cursor"] == cursor, "mission snapshot cursor mismatch")
                    events.put(snapshot)
    except Exception as exc:
        events.put(exc)


def next_matching(events, predicate, detail):
    end = time.monotonic() + 50
    last = []
    while time.monotonic() < end:
        try:
            snap = events.get(timeout=max(0.1, end - time.monotonic()))
        except queue.Empty:
            break
        if isinstance(snap, Exception):
            raise snap
        if predicate(snap):
            return snap
        last = [(r["agent_id"], r["status"], r["plan"]) for r in snap["active_fleet"] + snap["recent_runs"]]
    raise AssertionError(detail + " (last observed fleet " + str(last) + ")")


def scenario(work, dsn):
    with contextlib.ExitStack() as stack:
        model = stack.enter_context(listen(MissionModel, release=threading.Event()))

        def configure(role, cfg, env):
            cfg["dispatch"]["max_workers"] = 4
            cfg["durable"].update(lease_ttl="90s", heartbeat_interval="3s")
            cfg["providers"]["endpoints"]["chat"].update(timeout="110s", max_concurrency=4)
            cfg["profiles"]["primary"]["tool_names"] = ["plan_write", "current_time", "ask_user"]
            cfg["profiles"]["worker"] = dict(cfg["profiles"]["primary"])
            cfg["requires_approval"] = ["current_time"]

        runtime, _, gateway, _, tickets, launch = cluster(stack, work, dsn, "mission", model, configure)
        launch("runtime", "runtime", runtime)
        launch("gateway", "gateway", gateway)
        stack.callback(model.release.set)
        front = base(gateway)
        tokens = {k: call(front + "/v1/auth/passwordless", data={"handle": k,
                      "bootstrap_token": v})["access_token"] for k, v in tickets.items()}
        owner, other = tokens["owner"], tokens["other"]
        for token in tokens.values():
            call(front + "/v1/me/bootstrap", token=token, data={})
        api = front + "/v1/agent-api"
        mission = api + "/mission-control"
        events = queue.Queue()
        threading.Thread(target=follow, args=(mission + "/stream", owner, events), daemon=True).start()
        initial = next_matching(events, lambda v: not v["active_fleet"] and not v["action_inbox"], "initial fleet")
        runs = {}
        for kind, tool in [("plan", "plan_write"), ("approve", "current_time"), ("answer", "ask_user")]:
            agent = "mission-" + kind
            call(front + "/v1/agents", token=owner, data={"agent_id": agent, "archetype": "TASK_SPECIALIST",
                 "visibility": "PRIVATE", "version": {"system_prompt": "Use the assigned fixture tool.",
                 "sandbox_policy": "NONE", "tool_policy": {"allowed_tools": [tool], "always_loaded_tools": [tool]}}})
            session = call(front + "/v1/agents/" + agent + "/sessions", token=owner, data={})["id"]
            runs[kind] = call(api + "/sessions/" + session + "/messages", token=owner, data={"text": agent},
                              headers={"Idempotency-Key": agent})["run_id"]

        def blocked(snap):
            fleet = {r["run_id"]: r for r in snap["active_fleet"]}
            plan = fleet.get(runs["plan"], {})
            return ({r["run_id"] for r in snap["action_inbox"]} == {runs["approve"], runs["answer"]}
                    and plan.get("status") == "RUNNING" and plan["plan"]["completed"] == 1
                    and plan["plan"]["total"] == 2 and len(fleet) == 3)

        pending = next_matching(events, blocked, "SSE did not show two interactions and a running plan")
        check(blocked(call(mission, token=owner)), "GET and SSE disagree")
        foreign = call(mission, token=other)
        check(not foreign["active_fleet"] and not foreign["action_inbox"], "tenant scope crossed")
        inbox = {row["run_id"]: row["interaction"] for row in pending["action_inbox"]}
        for kind, route, decision in [("approve", "hitl", {"decision": "APPROVE"}),
                                      ("answer", "respond", {"option_ids": ["yes"]})]:
            rid = runs[kind]
            interaction = inbox[rid]
            args = {"interaction_id": interaction["interaction_id"], "call_id": interaction["call_id"], **decision}
            target = api + "/runs/" + rid + "/" + route
            check(status(target, token=other, data=args) in (403, 404), "foreign interaction accepted")
            call(target, token=owner, data=args)
        model.release.set()
        def finished(snap):
            completed = {r["run_id"] for r in snap["recent_runs"] if r["status"] == "COMPLETED"}
            return not snap["action_inbox"] and set(runs.values()) == completed
        final = next_matching(events, finished, "three completed runs did not reach the original stream")
        check(finished(call(mission, token=owner)), "GET missed completed fleet")
        with request(mission + "/stream", token=owner, headers={"Last-Event-ID": initial["cursor"]}) as resumed:
            event_type = None
            for line in resumed:
                if line.startswith(b"event:"):
                    event_type = line.split(b":", 1)[1].strip()
                if line.startswith(b"data:"):
                    check(event_type == b"mission.reset" and json.loads(line[5:])["cursor"] == final["cursor"],
                          "stale mission stream cursor did not reset to the current state")
                    break
            else:
                raise AssertionError("reconnected stream ended without a current snapshot")
        print(json.dumps({"processes": ["lamp-gateway", "lamp-runtime"], "sessions": len(runs),
              "peak_action_inbox": len(inbox), "plan_progress": [1, 2], "multiplexed_streams": 1,
              "completed_runs": len(runs), "foreign_owner_action": "denied", "resume": "current snapshot"}))


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="lamp-mission-e2e-") as directory, database() as dsn:
        work = Path(directory)
        subprocess.run(["go", "build", "-o", directory + "/", "./cmd/lamp-gateway", "./cmd/lamp-runtime"],
                       cwd=ROOT, check=True)
        subprocess.run(["go", "run", "./deploy/identity", "-out", str(work / "keys")], cwd=ROOT, check=True)
        scenario(work, dsn)
