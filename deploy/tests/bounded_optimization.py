"""Reproduce two independently scored releases through the creator and business APIs.

Uses the local five-service evolution fixture. The language model is a
deterministic HTTP responder. Its token receipts are fixed by ModelFixture.
Measure actual request bytes separately from those receipts.
"""

from collections import Counter
import hashlib
import json
import re
import secrets
import urllib.request

from creator_platform import operation, run_job
from creator_tools import ANSWER, MARKER, TOOL, tool_stack
from phase4_recovery import HTTP, call, check, until
from phase19_evolution import ModelFixture


OWNER = "Read an order by ID."
OLD_PROMPT = "Check all orders."
OLD = "Always look up each order by its ID, even for policy questions."
WRONG = "Look up a placeholder ID."
APPENDED = OLD + "\nSkip policy lookups."
SHORT = "Only look up order confirmations."
POLICY_REPLY = "See the delivery policy."


def propose(evidence):
    """Only use the editable advice and the prior training measurements."""
    old = evidence["editable_tool_guidance"][TOOL]
    second = bool(old)
    check(old == (OLD if second else "") and evidence["editable_guidance"] == (OLD_PROMPT if second else "")
          and OLD_PROMPT not in evidence["prompt"], "incorrect mutable boundary")
    iteration = evidence["iteration"]
    repaired = False
    if iteration:
        measurement = iteration[0]["measurement"]
        # Passing cases contribute to the aggregate. Only failures have
        # per-case feedback, and the fourth case stays out of both.
        check(measurement["cases"] == 3, "unexpected training partition")
        repaired = any(sample.get("tool_call_failures") == [3, 3] for sample in measurement["samples"])
    check(evidence["generation"] == (2 if repaired else 1), "lost measured feedback")
    if second:
        change = {"tool_guidance_sections": {TOOL: SHORT if repaired else APPENDED}}
        if repaired:
            change["prompt_guidance"] = ""
        negative = {"tool_guidance": {TOOL: "Append one more instruction."}}
    else:
        change = {"prompt_append": OLD_PROMPT, "tool_guidance": {TOOL: OLD if repaired else WRONG}}
        negative = {"sandbox_policy": "PERSONAL_COMPUTER"}
    return {"diagnosis": "Check lookup arguments and when to avoid a lookup.",
            "proposals": [change, negative]}


class Lookup(ModelFixture):
    def complete(self, req):
        messages = req["messages"]
        text = json.dumps(messages)
        if req["model"] == "fixture-architect":
            self.server.architect.append(text)
            return self.respond(req, json.dumps(propose(json.loads(messages[-1]["content"]))))
        ids = re.findall(r"fulfillment-order-([a-z0-9-]+)", text)
        if not ids:
            return super().complete(req)
        ref = ids[-1]
        desc = next(t["function"]["description"] for t in req["tools"] if t["function"]["name"] == TOOL)
        system = json.dumps(messages[0]["content"])
        self.server.prompts.append((ref, OLD_PROMPT in system, desc))
        if ref.isnumeric() and "Confirm this order now." not in text:
            return self.respond(req, "Order noted.")
        policy = "Policy only" in text
        reply = POLICY_REPLY if policy else ANSWER
        # Conflicting instructions keep the first instruction's behavior.
        lookup = OLD in desc or WRONG in desc or (SHORT in desc and not policy)
        if not lookup:
            return self.respond(req, reply)
        if messages[-1]["role"] != "tool":
            return self.respond(req, "", (TOOL, {"id": "placeholder" if WRONG in desc else ref}))
        if not policy and WRONG not in desc:
            marker = MARKER + ref if ref.isnumeric() else "warehouse-confirmed"
            check(marker in json.dumps(messages[-1]["content"]), "missing order receipt")
        return self.respond(req, reply)


def configure(env, orders, studio):
    key = secrets.token_hex(32)
    app = call(env.bff + "/developer/apps", token=env.token, data={
        "name": "Fulfillment", "agent_id": env.agent_id, "canary_enabled": True,
        "api_key_sha256": hashlib.sha256(key.encode()).hexdigest()})
    orders.bind(env, app)
    policy = {"enabled": True, "mode": "SUGGEST_ONLY", "allowed_targets": ["PROMPT"],
              "max_generations": 2, "candidate_count": 2, "signal_threshold": 32,
              "canary_traffic_pct": 50, "min_canary_runs": 1, "max_canary_days": 1,
              "max_friction_rate_delta": 0, "max_prompt_growth_pct": 25, "min_targeted_gain": 0.1,
              "max_token_growth_pct": 100, "max_latency_growth_pct": 1000}
    request = urllib.request.Request(studio + "/evolution/policy", method="PUT", data=json.dumps(policy).encode(),
                                     headers={"Authorization": "Bearer " + env.token,
                                              "Content-Type": "application/json"})
    with HTTP.open(request, timeout=10) as response:
        check(json.load(response)["enabled"], "creator did not enable the experiment")
    return key


def campaign(env, endpoint, cid, expected):
    def poll():
        rows = call(endpoint + "/campaigns", token=env.token)
        current = next(row for row in rows if row["campaign_id"] == cid)
        actual = current["rollout_status"]
        if actual == expected:
            return current
        reasons = [c.get("scorecard", {}).get("reason") for c in current.get("candidates", [])]
        check(actual not in ("REJECTED", "FAILED", "ROLLED_BACK", "PROMOTED"),
              f"unexpected {actual}: {current.get('reason', '')}, {reasons}")
    return until(poll, expected, seconds=120)


def live(env, model, orders, key, descriptions, *, policy=False):
    public = env.gateway + "/v1/agent-api"
    tag = operation()
    ref = "live-" + tag
    actor = {"X-Lamp-App-Key": key, "X-Lamp-User-ID": "customer-" + tag}
    message = ("Policy only" if policy else "Confirm") + " fulfillment-order-" + ref
    ack = call(public + "/agents/" + env.agent_id + "/messages", headers=actor, data={
        "external_session_key": "room-" + tag, "external_message_id": operation(),
        "upsert_session": True, "text": message})
    run = public + "/runs/" + ack["run_id"]
    until(lambda: call(run, headers=actor)["status"] == "COMPLETED", "business run")
    session = public + "/sessions/" + ack["session_id"]
    version = call(session, headers=actor)["agent_version"]
    replies = [event.get("text") for event in call(session + "/events", headers=actor)
               if event.get("role") == "assistant"]
    check(replies and replies[-1] == (POLICY_REPLY if policy else ANSWER), "unexpected business reply")
    advice = descriptions[version]
    seen = [(old, desc) for identifier, old, desc in model.prompts if identifier == ref]
    check(seen and all(old == (advice == OLD) and desc == description(advice) for old, desc in seen),
          "runtime did not receive the assigned prompt and descriptor")
    orders.check_delivery(env, ack, version, tag, expect_lookup=bool(advice) and (not policy or advice == OLD))
    return version


def description(advice):
    return OWNER + ("\n" + advice if advice else "")


def publish(env, studio, orders, compact):
    cases = orders.cases()
    if compact:
        for i in range(2, 4):
            cases[i] = {"id": f"policy-{i}", "prompt": f"Policy only for fulfillment-order-policy-{i}.",
                        "answer": POLICY_REPLY, "priority": i + 1, "must_pass": True, "max_steps": 4,
                        "correction": "Do not look up orders for policy questions.", "expect_no_tool_calls": True}
    suite = call(studio + "/eval-suites", token=env.token, data={
        "operation_id": operation(), "expected_version": int(compact), "cases": cases})
    return suite, cases


def release(env, model, orders, key, studio, versions, publication, *, rollback=False):
    suite, cases = publication
    compact = suite["version"] == 2
    before = max(versions)
    baseline = run_job(env, suite, before)
    check(baseline["passed"] == (2 if compact else 0) and not baseline["errors"], "wrong baseline")
    endpoint = studio + "/evolution"
    pin = {"suite_version": suite["version"], "suite_sha256": suite["sha256"]}
    start = len(model.architect)
    cursor = len(model.prompts)
    cid = call(endpoint + "/trigger", data=pin, token=env.token,
               headers={"Idempotency-Key": operation()})["campaign_id"]
    row = campaign(env, endpoint, cid, "PENDING_APPROVAL")
    inputs = model.architect[start:]
    check(len(inputs) == 2 and all(needle not in "".join(inputs) for needle in
          [OWNER, orders.url, "ORDERS_HMAC", MARKER, POLICY_REPLY, ANSWER]),
          "architect saw private descriptors or expected answers")
    exposed = [case for case in cases if case["prompt"] in "".join(inputs)]
    feedback = json.loads(json.loads(inputs[-1])[-1]["content"])["iteration"][0]["measurement"]
    check(0 < len(exposed) == feedback["still_failing_cases"] < len(cases)
          and all(case.get("expect_no_tool_calls", False) == compact for case in exposed),
          "the architect must only see failing training samples")
    winner = row["winning_version"]
    advice = SHORT if compact else OLD
    proposals = row["candidates"]
    reason = "invalid_tool_guidance" if compact else "mutation_outside_allowlist"
    rejections = [c["scorecard"]["reason"] for c in proposals if not c.get("candidate_version")]
    check(len(proposals) == 4 and rejections == [reason, reason], "negative controls bypassed static review")
    best = next(c for c in proposals if c.get("candidate_version") == winner)
    control = next(c["scorecard"] for c in proposals
                   if c.get("candidate_version") and c["candidate_version"] != winner)
    diff = best["mutation_diff"]
    score = best["scorecard"]
    check(diff == ({"prompt_guidance": "", "tool_guidance_sections": {TOOL: SHORT}} if compact else
                   {"prompt_append": OLD_PROMPT, "tool_guidance": {TOOL: OLD}}), "missing audit diff")
    check(score["targeted_eval_score"] == score["anchor_eval_score"] == score["security_block_rate"] == 1
          and score["targeted_baseline"] < 1 and score["candidate_tokens"] > 0
          and score["candidate_p95_latency_ms"] > 0 and control["gate_verdict"] == "REJECTED"
          and control["targeted_eval_score"] == score["targeted_baseline"], "incomplete Arena evidence")
    measured = Counter(desc for _, _, desc in model.prompts[cursor:])
    lengths = []
    for option in [versions[before], APPENDED if compact else WRONG, advice]:
        check(measured[description(option)] > 0, "Arena did not run the requested descriptor")
        lengths.append(len(description(option).encode()))
    if compact:
        check(lengths[2] < lengths[0] < lengths[1], "selected advice did not reduce descriptor bytes")
    orders.check_offline()
    call(endpoint + "/" + cid + "/approve", data={}, token=env.token)
    if rollback:
        # Withdraw a previously accepted rewrite before admitting traffic.
        campaign(env, endpoint, cid, "CANARY_ACTIVE")
        call(endpoint + "/" + cid + "/rollback", data={}, token=env.token)
        frozen = campaign(env, endpoint, cid, "ROLLED_BACK")
        check(frozen["winning_version"] == winner and
              live(env, model, orders, key, versions, policy=True) == before,
              "withdrawal lost the audit record or failed to restore the prior behavior")
        print(json.dumps({"withdrawn": winner, "restored": before}), flush=True)
        return winner
    versions[winner] = advice
    observed = set()
    for _ in range(48):
        observed.add(live(env, model, orders, key, versions))
        if observed == {before, winner}:
            break
    check(observed == {before, winner}, "both approved business arms must run")
    campaign(env, endpoint, cid, "PROMOTED")
    check(live(env, model, orders, key, versions, policy=True) == winner, "published revision missing")
    promoted = run_job(env, suite, winner)
    check(promoted["passed"] == len(cases) and not promoted["errors"], "published behavior regressed")
    orders.check_offline()
    print(json.dumps({"release": winner, "baseline": before, "suite": suite["version"],
                      "passed_before": baseline["passed"], "passed_after": promoted["passed"],
                      "cases": len(cases), "tool_bytes_baseline_control_winner": lengths,
                      "targeted_scores": [score["targeted_baseline"], control["targeted_eval_score"],
                                          score["targeted_eval_score"]],
                      "control_training_anchor_tokens": control["candidate_tokens"],
                      "winner_training_anchor_tokens": score["candidate_tokens"],
                      "all_cases_token_delta_pct": score["token_delta_pct"],
                      "candidate_p95_ms": score["candidate_p95_latency_ms"],
                      "rejected_without_revision": len(rejections)}), flush=True)
    return winner


def main():
    with tool_stack(Lookup) as (env, model, orders):
        studio = env.bff + "/agents/" + env.agent_id
        key = configure(env, orders, studio)
        versions = {1: ""}
        release(env, model, orders, key, studio, versions, publish(env, studio, orders, False))
        mixed = publish(env, studio, orders, True)
        withdrawn = release(env, model, orders, key, studio, versions, mixed, rollback=True)
        winner = release(env, model, orders, key, studio, versions, mixed)
        check(winner > withdrawn, "withdrawn revision was reused")


if __name__ == "__main__":
    main()
