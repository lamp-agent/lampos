"""One lost reply at the commit boundary of a local, idempotent MCP sink."""

import contextlib
import json
import signal
import sqlite3
import threading
import time
import uuid

from phase4_recovery import base, call, check, cluster, listen, status
from phase41_crash import EffectServer, PREFIX, TurnModel, at_status, decision, expected_key


TOOL = "apply_credit"
NAME = PREFIX + TOOL


@contextlib.contextmanager
def journal(path):
    with contextlib.closing(sqlite3.connect(path)) as conn, conn:
        yield conn


def balance(path):
    # Read committed state on a fresh connection, outside the request handler.
    with journal(path) as db:
        return db.execute("""SELECT (SELECT count(*) FROM attempts),
                             count(*), coalesce(sum(amount),0) FROM credits""").fetchone()


class Sink(EffectServer):
    def tool_result(self, name, count):
        server = self.server
        check(name == TOOL, "unexpected mutation")
        with server.lock:
            _, key = server.received[count - 1]
        with journal(server.path) as db:
            db.execute("INSERT INTO attempts VALUES (?)", (key,))
            db.execute("INSERT INTO credits VALUES (?, 7) ON CONFLICT DO NOTHING", (key,))
            receipt, = db.execute("SELECT rowid FROM credits WHERE operation=?", (key,)).fetchone()
        if count == 1:
            # Signal only after COMMIT. The first caller dies without the result.
            server.accepted.set()
            check(server.release.wait(20), "worker not stopped at the commit boundary")
        return {"content": [{"type": "text", "text": f"receipt-{receipt}"}]}


def exercise(work, dsn):
    path = work / "sink.sqlite"
    with journal(path) as db:
        db.execute("CREATE TABLE attempts (operation text NOT NULL)")
        db.execute("CREATE TABLE credits (operation text UNIQUE NOT NULL, amount integer NOT NULL)")

    with contextlib.ExitStack() as stack:
        model = stack.enter_context(listen(TurnModel, tool=NAME, arguments={}, calls=[],
                                            started=threading.Event(), release=threading.Event()))
        sink = stack.enter_context(listen(Sink, gate=None, names=[TOOL], path=path, received=[],
                                          lock=threading.Lock(), accepted=threading.Event(), release=threading.Event()))
        stack.callback(sink.release.set)
        model.release.set()

        def configure(role, cfg, env):
            grants = cfg.pop("passwordless_bootstrap")
            if role == "gateway":
                cfg["principals"] = [{k: g[k] for k in ("tenant_id", "user_id", "token_env")} for g in grants]
            cfg["profiles"]["primary"] = {"tool_names": [NAME]}
            cfg["mcp"] = [{"name": "local", "url": base(sink.server_port), "transport": "streamable_http",
                           "grants": [{"tenant_id": "recovery-owner", "user_id": "same-subject", "tools": [TOOL]}],
                           "tool_effects": {TOOL: "EXTERNAL_MUTATION"}}]

        a, b, edge, switch, principals, launch = cluster(stack, work, dsn, "recovery", model, configure)
        original = launch("runtime", "worker-a", a)
        launch("gateway", "gateway", edge)
        owner = principals["owner"]
        call(base(edge) + "/v1/me/bootstrap", token=owner, data={})
        api = base(edge) + "/v1/agent-api"
        agent = "capacity-credit"
        call(api + "/agents", token=owner, data={
            "agent_id": agent, "archetype": "COMPANION", "visibility": "PRIVATE",
            "version": {"system_prompt": "Apply a single test credit.", "sandbox_policy": "NONE",
                        "tool_policy": {"allowed_tools": [NAME], "allowed_mcp_servers": ["local"]}}})
        route = api + "/agents/" + agent
        call(route + "/sessions", token=owner, data={})
        receipt = call(route + "/messages", token=owner,
                       data={"text": "Authorize one test credit.", "idempotency_key": uuid.uuid4().hex})
        run_id = receipt["run_id"]
        run_url = base(edge) + "/v1/runs/" + run_id
        hitl = api + "/runs/" + run_id + "/hitl"
        first = at_status(run_url, owner, "WAITING_APPROVAL")["interaction"]
        check(first["tool_name"] == NAME and not sink.received, "mutation prior to approval")
        call(hitl, token=owner, data=decision(first))
        check(sink.accepted.wait(12), "no mutation received")
        launch("runtime", "worker-b", b)
        switch.target = b
        leased = call(run_url, token=owner)
        check(leased["status"] == "RUNNING" and leased["phase"] == "TOOL_DISPATCHING" and leased["lease_owner"],
              "expected an active dispatch")
        key = expected_key(run_id)
        check(balance(path) == (1, 1, 7) and sink.received == [(TOOL, key)], "unexpected first commit")

        start = time.monotonic()
        original.kill()
        check(original.wait(3) == -signal.SIGKILL, "failed to stop the original worker")
        sink.release.set()
        parked = at_status(run_url, owner, "WAITING_APPROVAL")
        elapsed = time.monotonic() - start
        second = parked["interaction"]
        check(parked["lease_epoch"] == leased["lease_epoch"] + 1 and
              second["risk_reason"] == "uncertain_side_effect_recovery" and second["tool_name"] == NAME and
              second["interaction_id"] != first["interaction_id"], "lost the independent recovery gate")
        check(status(hitl, token=principals["other"], data=decision(second)) in (403, 404), "foreign approval")
        check(balance(path) == (1, 1, 7) and len(sink.received) == 1 and model.calls == [("worker-a", [])],
              "automatic replay before reconciliation")

        # The test operator has queried the ledger and verified replay with
        # this exact operation key returns the first result, with no new credit.
        call(hitl, token=owner, data=decision(second))
        done = at_status(run_url, owner, "COMPLETED")
        attempts, effects, total = balance(path)
        check((attempts, effects, total) == (2, 1, 7) and sink.received == [(TOOL, key)] * 2,
              "lost idempotency after recovery")
        check([node for node, _ in model.calls] == ["worker-a", "worker-b"] and
              json.loads(model.calls[1][1][0])["content"][0]["text"] == "receipt-1",
              "new worker did not use the original credit receipt")
        return {"signal": "SIGKILL", "trigger": leased["phase"], "review": second["risk_reason"],
                "epochs": [leased["lease_epoch"], parked["lease_epoch"], done["lease_epoch"]],
                "to_recovery_review_ms": round(elapsed * 1000, 3), "wire_attempts": attempts,
                "committed_effects": effects, "total_credits": total, "passed": True}
