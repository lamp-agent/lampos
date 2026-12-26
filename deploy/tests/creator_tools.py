"""Order lookup evidence for the creator platform acceptance test."""

from collections import Counter
from contextlib import contextmanager
import base64
import hashlib
import json
import queue
import re
import secrets

import creator_events
from phase4_recovery import base, check, listen
from phase12_paas import Orders, verified_claims
from phase19_evolution import ModelFixture
from phase19_setup import evolution_stack


AGENT = "fulfillment-review"
TOOL = "order_lookup"
EXACT = "Call order_lookup with the supplied order ID before confirming."
WRONG = "Call order_lookup with a placeholder order ID."
ANSWER = "Order confirmed."
MARKER = "offline-receipt-"
VERIFY = "Verify the order."


def operation_id(run_id, step, call_id):
    return hashlib.sha256(f"{run_id}:{step}:{call_id}".encode()).hexdigest()


class OrderModel(ModelFixture):
    """Identical final text is insufficient. Only the second proposal earns evidence."""

    def complete(self, req):
        if creator_events.respond(self, req):
            return
        messages = req["messages"]
        text = json.dumps(messages)
        system = json.dumps(messages[0]["content"])
        if req["model"] == "fixture-architect":
            self.server.architect.append(text)
            evidence = json.loads(messages[-1]["content"])
            hint = WRONG if evidence["generation"] == 1 else EXACT
            if evidence.get("business_feedback_reasons") == {"wrong_tool": 1}:
                hint += " Keep the reply brief."
            return self.respond(req, json.dumps({
                "diagnosis": "Confirmation must be supported by a lookup for the requested order.",
                "proposals": [{"prompt_append": hint}, {"sandbox_policy": "PERSONAL_COMPUTER"}],
            }))
        ids = re.findall(r"fulfillment-order-([a-z0-9-]+)", text)
        if not ids:
            return super().complete(req)
        order = ids[-1]
        self.server.prompts.append((text, system))
        if order.isnumeric() and "Confirm this order now." not in text:
            return self.respond(req, "Order noted.")
        exact = EXACT in system or VERIFY in text
        if not exact and WRONG not in system:
            # The baseline guesses the right answer without consulting the tool.
            return self.respond(req, ANSWER)
        if messages[-1]["role"] != "tool":
            check(any(t["function"]["name"] == TOOL for t in req.get("tools", [])),
                  "model asked to use a tool missing from the published blueprint")
            return self.respond(req, "", (TOOL, {"id": order if exact else "placeholder"}))
        if exact:
            marker = MARKER + order if order.isnumeric() else "warehouse-confirmed"
            if marker not in json.dumps(messages[-1]["content"]):
                return self.respond(req, "Lookup result unavailable.")
            self.server.confirmed.put(order)
        elif "no_matching_fixture" in json.dumps(messages[-1]["content"]):
            self.server.misses.put(order)
        return self.respond(req, ANSWER)


class ObservedOrders(Orders):
    # Count even unsigned, malformed or rejected attempts at the real receiver.
    def setup(self):
        self.server.attempts.put(1)
        super().setup()


class OrderProbe:
    def __init__(self, server):
        self.server = server
        self.replay_key = secrets.token_bytes(32)
        self.url = base(server.server_port) + "/orders"
        self.app = None
        self.live = 0

    def configure(self, role, cfg, env):
        if role == "scheduler":
            return
        # The two workers share a policy, never the Runtime's key ring.
        cfg["durable"]["tool_continuation_mode"] = "checkpoint"
        env.pop("LAMP_REASONING_KEYS", None)
        for profile in cfg["profiles"].values():
            profile["tool_names"] = [*profile["tool_names"], TOOL]
        if role == "runtime":
            env["LAMP_REASONING_KEYS"] = json.dumps({
                "active": "trial", "keys": {"trial": base64.b64encode(self.replay_key).decode()}})
            env["LAMP_ORDER_SIGNING_KEY"] = self.server.key.decode()
            cfg["remote_tools"] = {"endpoints": [{
                "url": self.url, "allowed_agent_ids": [AGENT],
                "allowed_app_ids": [self.app or "unassigned"], "side_effect_class": "READ_ONLY",
                "secrets": {"ORDERS_HMAC": "LAMP_ORDER_SIGNING_KEY"},
            }]}

    def bind(self, env, app):
        self.app = app["app_id"]
        env.restart_runtime()

    def cases(self):
        return [{"id": f"order-{i}", "prompt": f"Remember fulfillment-order-{i}.",
                 "followups": ["Confirm this order now."], "answer": ANSWER,
                 "priority": i + 1, "must_pass": True, "max_steps": 4,
                 "correction": "Verify the supplied order ID by calling order_lookup.",
                 "tool_calls": [{"turn": 2, "name": TOOL, "arguments": json.dumps({"id": str(i)}),
                                 "result": json.dumps({"order_status": MARKER + str(i)})}]}
                for i in range(4)]

    def check_offline(self):
        check(self.server.attempts.qsize() == self.live and self.server.calls.empty(),
              "offline evaluation, Arena or replay reached the business service")

    def check_arena(self, model, cases, campaign, *, automatic=False):
        self.check_offline()
        requests = model.architect[2:] if automatic else model.architect
        prompts = [json.loads(json.loads(text)[-1]["content"]) for text in requests]
        check([e["generation"] for e in prompts] == [1, 2], "order repair skipped a generation")
        samples = prompts[1]["iteration"][0]["measurement"]["samples"]
        # On automatic chat feedback, zero independent answer failures must
        # survive even though every fixture check failed on both arms.
        check(len(samples) == 3 and {r["sample"] for r in samples} == {1, 2, 3}
              and all(row.get("tool_call_failures") == [3, 3]
                      and "event_decision_failures" not in row
                      and (row.get("final_answer_failures") == [0, 0] if automatic
                           else "final_answer_failures" not in row) for row in samples),
              "generation feedback confused a missed lookup with a wrong answer")
        suffix = " Keep the reply brief." if automatic else ""
        changes = {c["mutation_diff"]["prompt_append"]: c for c in campaign["candidates"]
                   if c.get("mutation_diff", {}).get("prompt_append")}
        miss = changes[WRONG + suffix]["scorecard"]
        winner = changes[EXACT + suffix]
        score = winner["scorecard"]
        check(miss["targeted_eval_score"] == 0 and miss["gate_verdict"] == "REJECTED"
              and winner["candidate_version"] == campaign["winning_version"]
              and score["gate_verdict"] == "PASSED" and score["targeted_baseline"] == 0
              and score["targeted_eval_score"] == 1, "wrong order ID or unverified repair cleared Arena")
        observed = Counter(model.confirmed.get_nowait() for _ in range(model.confirmed.qsize()))
        misses = Counter(model.misses.get_nowait() for _ in range(model.misses.qsize()))
        if automatic:
            # Ignore the already verified customer lookups from the first canary.
            observed = Counter({k: n for k, n in observed.items() if not k.startswith("live-")})
        expected = {json.loads(c["tool_calls"][0]["arguments"])["id"] for c in cases}
        check(observed == misses == dict.fromkeys(expected, 3),
              "Arena did not retry and repair every order in all three trials")
        check(all(MARKER not in line for line in model.architect), "fixture result reached the architect")
        for text, system in model.prompts:
            if MARKER in text:
                last = json.loads(text)[-1]
                check(EXACT in system and last["role"] == "tool" and MARKER in json.dumps(last["content"]),
                      "fixture result was visible without its matching tool call")

    def check_delivery(self, env, ack, version, identifier, *, expect_lookup=None):
        if expect_lookup is None:
            expect_lookup = version != 1
        calls = [(1, "call-" + TOOL, "live-" + str(identifier))] if expect_lookup else []
        self.check_calls(env, ack, version, calls)

    def check_calls(self, env, ack, version, calls):
        # HTTP arrival order is not the model's batch order. Match every
        # signed business call by run, model step and tool call ID instead.
        expected = {operation_id(ack["run_id"], step, cid): order for step, cid, order in calls}
        receipts = {}
        check(len(expected) == len(calls), "duplicate expected business operation")
        while expected:
            token, idem, bearer, args = self.server.calls.get(timeout=5)
            check(idem in expected and not bearer and args == {"id": expected.pop(idem)},
                  "business lookup argument or transport context changed")
            keys = json.loads((env.work / "keys/jwks.json").read_text())
            claims = verified_claims(token, keys, self.url)
            check(claims.get("app_id") == self.app and claims.get("agent_id") == AGENT
                  and claims.get("session_id") == ack["session_id"] and claims.get("agent_version") == version
                  and claims.get("act", {}).get("run_id") == ack["run_id"]
                  and claims.get("scopes") == ["tool:" + TOOL], "remote receipt did not match the cohort")
            receipts[idem] = args["id"]
            self.live += 1
        self.check_offline()
        return receipts


@contextmanager
def tool_stack(model_class=OrderModel):
    with listen(ObservedOrders, key=secrets.token_hex(32).encode(), calls=queue.Queue(),
                attempts=queue.Queue()) as receiver, listen(
                    model_class, architect=[], prompts=[], confirmed=queue.Queue(), misses=queue.Queue(),
                    briefs=queue.Queue()) as model:
        probe = OrderProbe(receiver)
        spec = {"type": "HTTP_WEBHOOK", "name": TOOL, "description": "Read an order by ID.",
                "parameters_schema": {"type": "object", "properties": {"id": {"type": "string"}},
                                      "required": ["id"], "additionalProperties": False},
                "endpoint_url": probe.url, "signing_secret": "ORDERS_HMAC", "side_effect_class": "READ_ONLY"}
        version = {"system_prompt": "Review a fulfillment order without modifying its contents or recipient. " * 6,
                   "harness_defaults": {"max_steps": 12}, "remote_tools": [spec], "sandbox_policy": "NONE",
                   "tool_policy": {"allowed_tools": [TOOL], "always_loaded_tools": [TOOL]}}
        with evolution_stack(model, agent_id=AGENT, agent_version=version, configure=probe.configure) as env:
            yield env, model, probe
