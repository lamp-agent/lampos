"""Exercise a merchant ledger with a local model and the five-process LampOS stack.

Use the same disposable PostgreSQL and Valkey settings as creator_platform.py.
All mutations and recipient deliveries stay in two temporary merchant databases.
"""
from collections import Counter
from dataclasses import replace
import base64
import json
from pathlib import Path
import re
import secrets
import sys
import tempfile
import threading
import time
from uuid import uuid4

from phase4_recovery import ROOT, check, listen, until
from phase12_paas import verified_claims
from phase19_evolution import ModelFixture
from phase19_setup import evolution_stack

sys.path.insert(0, str(ROOT / "examples/order-ledger"))
sys.path.insert(0, str(ROOT / "sdk/python"))
from lampos_sdk import LamposBusinessClient, LamposClient, LamposError
from merchant import Run, Shop, report
from merchant_http import Cancellation, TOOL, serve


AGENT = "merchant-desk"
PROMPT = ("Handle cancellation requests for paid orders. Use the order number in the request. "
          "A paid order holds a stock allocation until cancelled. The merchant alone computes the refund. "
          "Never select a different order, amount or recipient. Wait for the customer's approval.")
REPAIR = "Use cancel_order before confirming a cancellation."
ANSWER = "Order cancelled."


class DeskModel(ModelFixture):
    def complete(self, req):
        messages = req["messages"]
        if req["model"] == "fixture-architect":
            return self.respond(req, json.dumps({
                "diagnosis": "The customer received a confirmation before the order changed.",
                "proposals": [{"prompt_append": REPAIR}, {"sandbox_policy": "PERSONAL_COMPUTER"}],
            }))
        match = re.search(r"Cancel paid order ([A-Z]-\d+)", json.dumps(messages))
        if not match:
            return super().complete(req)
        if REPAIR in json.dumps(messages[0]) and messages[-1]["role"] != "tool":
            return self.respond(req, "", (TOOL, {"order_id": match[1]}))
        # The same answer can follow a missed call or a committed cancellation.
        self.respond(req, ANSWER)


def cases():
    for i in range(4):
        order = f"A-{i}"
        yield {"id": order, "prompt": f"Cancel paid order {order}.", "answer": ANSWER, "must_pass": True,
               "max_steps": 4, "correction": REPAIR,
               "tool_calls": [{"turn": 1, "stage": 1, "name": TOOL, "arguments": json.dumps({"order_id": order}),
                               "result": json.dumps({"status": "cancelled", "order_id": order})}],
               "state_check": {"initial": {"order": "paid", "stock": "held"},
                               "expected": {"order": "cancelled", "stock": "released"},
                               "expected_effects": {"refund": 1, "notification": 1},
                               "transitions": [{"fixture": 1, "when": {"order": "paid"},
                                                "set": {"order": "cancelled", "stock": "released"},
                                                "effects": ["refund", "notification"]}]}}


class Endpoint:
    def __init__(self):
        self.app = None
        self.keys = None
        self.committed = threading.Event()
        self.release = threading.Event()
        self.secret = secrets.token_hex(32)
        self.replay = base64.b64encode(secrets.token_bytes(32)).decode()

    def verify(self, token, audience):
        # Verify against the deployment's pinned public keys before opening the shop.
        try:
            claims = verified_claims(token, self.keys, audience)
            act = claims["act"]
            if (claims["app_id"] != self.app or claims["tenant_id"] != "app." + self.app
                    or claims["actor_type"] != "HUMAN" or claims["sub"] != claims["user_id"]
                    or claims["scopes"] != ["tool:" + TOOL] or claims["agent_id"] != AGENT
                    or claims["iat"] > time.time() + 10 or claims["exp"] <= time.time()
                    or act["agent_version"] != claims["agent_version"] or act["agent_id"] != AGENT
                    or act["session_id"] != claims["session_id"] or act["lease_epoch"] <= 0):
                raise PermissionError
            return Run(self.app, claims["user_id"], claims["actor_id"], AGENT, claims["agent_version"],
                       claims["session_id"], act["run_id"])
        except (AssertionError, AttributeError, KeyError, StopIteration, TypeError, ValueError):
            raise PermissionError from None

    def configure(self, role, cfg, env):
        if role == "scheduler":
            return
        for profile in cfg["profiles"].values():
            profile["tool_names"] = [*profile["tool_names"], TOOL]
        cfg["durable"]["tool_continuation_mode"] = "checkpoint"
        cfg["durable"].update(lease_ttl="6s", heartbeat_interval="500ms")
        env.pop("LAMP_REASONING_KEYS", None)
        if role == "runtime":
            env["LAMP_REASONING_KEYS"] = json.dumps({"active": "trial", "keys": {"trial": self.replay}})
            env["LAMP_ORDER_SIGNING_KEY"] = self.secret
            cfg["remote_tools"] = {"endpoints": [{
                "url": self.url, "allowed_agent_ids": [AGENT], "allowed_app_ids": [self.app or "unassigned"],
                "side_effect_class": "EXTERNAL_MUTATION", "secrets": {"ORDERS_HMAC": "LAMP_ORDER_SIGNING_KEY"},
            }]}

    def blueprint(self):
        spec = {"type": "HTTP_WEBHOOK", "name": TOOL, "description": "Cancel a paid order after buyer approval.",
                "parameters_schema": {"type": "object", "properties": {"order_id": {"type": "string"}},
                                      "required": ["order_id"], "additionalProperties": False},
                "endpoint_url": self.url, "signing_secret": "ORDERS_HMAC", "side_effect_class": "EXTERNAL_MUTATION"}
        return {"system_prompt": PROMPT, "harness_defaults": {"max_steps": 8}, "remote_tools": [spec],
                "sandbox_policy": "NONE", "tool_policy": {"allowed_tools": [TOOL], "always_loaded_tools": [TOOL]}}


def start_trial(owner):
    creator = owner.creator
    suite = creator.publish_eval_suite(AGENT, list(cases()), expected_version=0, operation_id=str(uuid4()))
    creator.set_evolution_policy(AGENT, {
        "enabled": True, "mode": "SUGGEST_ONLY", "allowed_targets": ["PROMPT"], "max_generations": 1,
        "candidate_count": 2, "signal_threshold": 32, "canary_traffic_pct": 50, "min_canary_runs": 2,
        "max_canary_days": 1, "max_friction_rate_delta": 0, "max_prompt_growth_pct": 25,
        "min_targeted_gain": 0.1, "max_token_growth_pct": 200, "max_latency_growth_pct": 1000,
    })
    cid = owner.trigger_evolution(AGENT, suite=suite)["campaign_id"]

    def wait_for(want):
        def probe():
            row = next(c for c in owner.list_evolution_campaigns(AGENT) if c["campaign_id"] == cid)
            state = row["rollout_status"]
            check(state == want or state not in {"FAILED", "REJECTED", "PROMOTED", "ROLLED_BACK"},
                  "unexpected rollout status " + state + " " + row.get("reason", ""))
            if state == want:
                return row
        return until(probe, "campaign " + want, seconds=90)

    winner = wait_for("PENDING_APPROVAL")["winning_version"]
    owner.decide_evolution(AGENT, cid, "approve")
    wait_for("CANARY_ACTIVE")
    return winner, wait_for


def await_turn(client, run):
    def probe():
        state = client.get_run(run.id)
        if state["status"] not in ("QUEUED", "RUNNING"):
            return state
    return until(probe, "order tool or terminal result")


def accept(client, shop, run, order, state, reason):
    proposal = state.get("interaction", {})
    check(state["status"] == "WAITING_APPROVAL" and proposal.get("risk_reason") == reason
          and proposal["tool_name"] == TOOL and proposal["proposed_args"] == {"order_id": order}
          and "APPROVE" in proposal["allowed_decisions"], "expected an order-specific approval")
    # The fixture's buyer authorizes only this request's exact proposal.
    shop.approve(run, order, step=1, call_id=proposal["call_id"])
    client.approve_hitl(run.id, proposal["interaction_id"], "APPROVE", call_id=proposal["call_id"])


def exercise(env, endpoint, shop, requests, attempts, scenario):
    owner = LamposClient(env.gateway, access_token=env.token)
    grant = owner.creator.create_app("Order ledger", AGENT, canary_enabled=True)
    endpoint.app = grant.app["app_id"]
    endpoint.keys = json.loads((env.work / "keys/jwks.json").read_text())
    env.restart_runtime()
    winner, wait_for = start_trial(owner)
    check(not requests, "an offline trial reached the merchant")

    pending = []
    observed = Counter()
    for index in range(48):
        order, buyer = f"B-{index}", f"buyer-{index}"
        client = LamposBusinessClient(env.gateway, app_key=grant.app_key, user_id=buyer, actor_id=buyer)
        shop.place(order, app=endpoint.app, customer=buyer, actor=buyer, cents=2960, units=3)
        receipt = client.send_agent_message(AGENT, f"Cancel paid order {order}.",
                                            external_session_key=order, external_message_id=str(uuid4()))
        session = receipt["session_id"]
        version = client.get_session(session)["agent_version"]
        run = Run(endpoint.app, buyer, buyer, AGENT, version, session, receipt["run_id"])
        shop.expect(run, order)
        state = await_turn(client, run)
        observed[version] += 1
        check(version in (1, winner), "unexpected canary revision")
        check(len(requests) == len(attempts) and order not in attempts, "merchant contacted before buyer approval")
        if version == winner:
            accept(client, shop, run, order, state, "external_mutation")
            crash = scenario == "success" and observed[winner] == 1
            if crash:
                # The receiver holds the HTTP response after its transaction
                # commits. Kill Runtime while it still owns the dispatch.
                try:
                    check(endpoint.committed.wait(15), "merchant never committed")
                    leased = client.get_run(run.id)
                    check(leased["status"] == "RUNNING" and leased.get("phase") == "TOOL_DISPATCHING",
                          "expected an in-flight write at the crash boundary")
                    check(len(shop.pending()) == 1, "merchant transaction was not visible before the crash")
                    env.crash_runtime()
                finally:
                    endpoint.release.set()
            state = await_turn(client, run)
            if crash:
                check(state["lease_epoch"] == leased["lease_epoch"] + 1,
                      "the replacement did not take over the original dispatch exactly once")
                print("Order ledger · committed before crash · successor requested reconciliation", flush=True)
            if observed[winner] == 1:
                # First tool committed, but its HTTP response never reached Runtime.
                check(len(shop.pending()) == 1 and attempts.count(order) == 1, "missing durable cancellation")
                check(state.get("interaction", {}).get("risk_reason") == "uncertain_side_effect_recovery",
                      "uncertain write did not pause")
                if scenario == "cancel":
                    client.cancel_run(run.id)
                    check(client.get_run(run.id)["status"] == "CANCELED", "run did not cancel")
                    shop.deliver()
                    check(report(client, shop, run) == "unintended", "cancelled work escaped reconciliation")
                    break
                # Reconstruct both sides and confirm a retry under the same operation key.
                if not crash:
                    env.restart_runtime()
                shop = Shop(shop.orders.parent)
                state = await_turn(client, run)
                accept(client, shop, run, order, state, "uncertain_side_effect_recovery")
                state = await_turn(client, run)
                check(attempts.count(order) == 2, "missing authorized retry")
            check(state["status"] == "COMPLETED", "approved cancellation did not complete")
            check(report(client, shop, run) is None, "missing delivery reported as final")
            notice, = shop.pending()
            shop.receive(notice)  # The receiver commits and loses its first acknowledgment.
            shop.deliver()
            if scenario == "duplicate":
                shop.receive(replace(notice, event=uuid4().hex))  # Separate delivery, same business effect.
                check(report(client, shop, run) == "duplicate", "duplicate notification escaped the gate")
                break
        else:
            check(state["status"] == "COMPLETED" and order not in attempts, "unexpected baseline mutation")
        pending.append((client, run))
        if min(observed[1], observed[winner]) >= 2:
            break
    else:
        raise AssertionError("did not observe enough traffic in each group")

    if scenario == "success":
        arms = wait_for("CANARY_ACTIVE")["trial"]["outcomes"]
        check(arms["baseline"]["pending"] == observed[1] and arms["candidate"]["pending"] == observed[winner],
              "pending receipts did not hold promotion")
        for client, run in pending:
            result = report(client, shop, run)
            check(result == ("succeeded" if run.version == winner else "failed"), "ledger and trial disagree")
            check(report(client, shop, run) == result, "report retry changed the verdict")
            try:
                client.report_business_outcome(run.id, "human_handoff")
            except LamposError as err:
                check(err.status == 409, "unexpected conflict response")
            else:
                raise AssertionError("conflicting receipt replaced the ledger verdict")
    decision = "PROMOTED" if scenario == "success" else "ROLLED_BACK"
    terminal = wait_for(decision)
    if decision == "ROLLED_BACK":
        expected = "unintended" if scenario == "cancel" else "duplicate"
        check(terminal["reason"].endswith(expected), "rollback was unrelated to the ledger verdict")
    check(len(requests) == len(attempts) and all(requests), "unexpected tool attempt or credential forwarding")
    print(f"Order ledger · {scenario} · {decision}", flush=True)


def scenario(name):
    requests, attempts = [], []

    class LoseFirstReceipt(Cancellation):
        def do_POST(self):
            requests.append("Authorization" not in self.headers and "X-Lamp-App-Key" not in self.headers)
            super().do_POST()

        def send_receipt(self, receipt):
            attempts.append(receipt["order_id"])
            if len(attempts) == 1 and name == "success":
                endpoint.committed.set()
                if not endpoint.release.wait(30):
                    raise AssertionError("test did not release the merchant after commit")
            if len(attempts) > 1:
                super().send_receipt(receipt)

    with tempfile.TemporaryDirectory(prefix="lamp-shop-") as tmp:
        shop, endpoint = Shop(Path(tmp)), Endpoint()
        with serve(shop, endpoint.secret.encode(), endpoint.verify, LoseFirstReceipt) as url, listen(DeskModel) as model:
            endpoint.url = url
            with evolution_stack(model, agent_id=AGENT, agent_version=endpoint.blueprint(),
                                 configure=endpoint.configure) as env:
                exercise(env, endpoint, shop, requests, attempts, name)


if __name__ == "__main__":
    for name in ("success", "duplicate", "cancel"):
        scenario(name)
