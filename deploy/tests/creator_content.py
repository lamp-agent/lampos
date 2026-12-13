"""A subscriber reports bad copy on a correctly published alert, before any rollout."""

from collections import Counter
import hashlib
import json
import secrets
import urllib.request
import uuid

import creator_event_cases as stock
from creator_briefings import Inventory
from creator_events import SUPPRESS
from creator_feedback import check_aggregate
from phase4_recovery import HTTP, call, check, listen, until
from phase12_paas import table_count
from phase19_evolution import ModelFixture
from phase19_setup import evolution_stack


GENERIC = "Use a generic notice for zero stock."
SILENCE = "Skip the notice when the available count is zero."
REPAIR = "Copy the item identifier from the inventory record even when the count is zero."
WRONG = "Restock unrelated-SKU."
MISMATCH = "Briefing content mismatched in 3/3 trials."


def measured_failures(evidence):
    # Replacing the notice with silence removes the copy error but creates
    # a new decision error. Compare both measurements on the same sample.
    failures = set()
    for prior in evidence.get("iteration") or []:
        sample, = prior["measurement"]["samples"]
        check(sample["sample"] == 1, "wrong briefing training sample")
        failures.add((tuple(sample["event_decision_failures"]), tuple(sample["briefing_content_failures"])))
    return failures == {((0, 0), (3, 3)), ((0, 3), (3, 0))}


class ContentModel(ModelFixture):
    def complete(self, req):
        messages = req["messages"]
        text = json.dumps(messages)
        if req["model"] == "fixture-architect":
            self.server.architect.append(text)
            evidence = json.loads(messages[-1]["content"])
            proposals = [{"prompt_append": GENERIC}, {"prompt_append": SILENCE}]
            if measured_failures(evidence):
                proposals = [{"prompt_append": REPAIR}, {"sandbox_policy": "PERSONAL_COMPUTER"}]
            return self.respond(req, json.dumps({"diagnosis": "Review the inventory alert wording.",
                                                 "proposals": proposals}))
        if stock.QUESTION in text:
            return self.respond(req, stock.REPLY)
        live = req["model"] == "fixture-live" and stock.SUBSCRIPTION in text
        if not live and stock.PREFIX not in text:
            return super().complete(req)
        check("Restock bin-" not in text and stock.CORRECTION not in text and
              [t["function"]["name"] for t in req.get("tools", [])] == [SUPPRESS],
              "wrong tools or private grading data in briefing")
        content, = [m["content"] for m in messages if m["role"] == "user"]
        if isinstance(content, list):
            content = "\n".join(part["text"] for part in content)
        batch = json.loads(content[content.index("{"):content.rindex("}") + 1])
        event, = batch["external_events"]
        payload = event["payload"]
        system = json.dumps(messages[0]["content"])
        mode = next((hint for hint in (GENERIC, SILENCE, REPAIR) if hint in system), "baseline")
        notice = None
        if payload["available"] < payload["reorder_point"]:
            notice = "Restock " + payload["item"] + "."
            if payload["available"] == 0:
                notice = {"baseline": WRONG, GENERIC: "Out of stock.", SILENCE: None, REPAIR: notice}[mode]
        if live:
            check(mode == "baseline" and batch["instruction"] == stock.SUBSCRIPTION,
                  "customer alert used a candidate before approval")
            self.server.dispatches.append((event["external_event_id"], payload))
        else:
            check(event["external_event_id"] == "fixture-1", "customer alert reached the evaluator")
            self.server.trials.append((mode, batch["instruction"], notice))
        if notice:
            return self.respond(req, notice)
        return self.respond(req, "", (SUPPRESS, {"reason": stock.SILENT_REASON}))


def check_repair(model, cases, proposal):
    target, = [c for c in cases if json.loads(c["event_payload"])["available"] == 0]
    check(not target["must_pass"], "mandatory-case gate masks the reported failure")
    inputs = [json.loads(json.loads(request)[-1]["content"]) for request in model.architect]
    check([e["generation"] for e in inputs] == [1, 2] and measured_failures(inputs[1]),
          "architect did not distinguish incorrect copy from a missed notification")
    for evidence in inputs:
        task, = evidence["task_prompts"]
        check(task["prompt"] == target["prompt"] and MISMATCH in task["failed_attempt_summary"]
              and "Event decision mismatched in 0/3 trials." in task["failed_attempt_summary"]
              and json.loads(task["synthetic_event"]) == json.loads(target["event_payload"]),
              "architect did not receive the single reproducible content failure")
    expected = {}
    for mode, notice in (("baseline", WRONG), (GENERIC, "Out of stock."), (SILENCE, None), (REPAIR, target["answer"])):
        for case in cases:
            expected[mode, case["prompt"], notice if case == target else case["answer"] or None] = 3
    check(Counter(model.trials) == expected, "incomplete or inconsistent briefing replay across training and holdout")
    candidates = {c["mutation_diff"]["prompt_append"]: c for c in proposal["candidates"]
                  if c.get("mutation_diff", {}).get("prompt_append")}
    generic, silent, winner = (candidates[k]["scorecard"] for k in (GENERIC, SILENCE, REPAIR))
    check(generic["gate_verdict"] == silent["gate_verdict"] == "REJECTED"
          and "reported training failures not repaired without regression" in generic["reason"]
          and "required event decisions not matched" in silent["reason"]
          and winner["gate_verdict"] == "PASSED" and winner["targeted_eval_score"] == 1
          and abs(winner["targeted_baseline"] - 2 / 3) < 1e-9
          and proposal["winning_version"] == candidates[REPAIR]["candidate_version"],
          "only matching both the original decision and the required notification can repair a content report")


def scenario(env, model, run_job):
    studio = env.bff + "/agents/" + env.agent_id
    key = secrets.token_hex(32)
    app = call(env.bff + "/developer/apps", token=env.token, data={
        "name": "Inventory reviews", "agent_id": env.agent_id, "canary_enabled": True,
        "api_key_sha256": hashlib.sha256(key.encode()).hexdigest(),
    })
    cases = stock.cases()
    ref = call(studio + "/eval-suites", token=env.token, data={
        "operation_id": str(uuid.uuid4()), "expected_version": 0, "cases": cases,
    })
    job = run_job(env, ref, 1)
    failure, = [row for row in job["cases"] if row["status"] == "FAILED"]
    check(job["event_metrics"] == stock.expected_metrics(False) and job["passed"] == 3 and job["errors"] == 0
          and failure["event_decision"] == "publish" and failure["error_code"] == "answer_mismatch"
          and failure["output"] == WRONG, "expected perfect decision rates with one wrong notification")
    model.trials.clear()
    policy = {"enabled": True, "mode": "SUGGEST_ONLY", "allowed_targets": ["PROMPT"],
              "max_generations": 2, "candidate_count": 2, "signal_threshold": 1,
              "canary_traffic_pct": 50, "min_canary_runs": 2, "max_canary_days": 1,
              "max_friction_rate_delta": 0, "max_prompt_growth_pct": 25, "min_targeted_gain": 0.1,
              "max_token_growth_pct": 100, "max_latency_growth_pct": 1000}
    req = urllib.request.Request(studio + "/evolution/policy", method="PUT", data=json.dumps(policy).encode(),
                                 headers={"Authorization": "Bearer " + env.token, "Content-Type": "application/json"})
    with HTTP.open(req, timeout=10) as res:
        check(json.load(res)["enabled"], "content review policy refused")

    headers = {"X-Lamp-App-Key": key, "X-Lamp-User-ID": "subscriber-" + uuid.uuid4().hex}
    private = {key, headers["X-Lamp-User-ID"], WRONG, stock.CORRECTION,
               "Restock bin-", "_briefing_gate", "training_content_v4", "expect_suppressed"}
    campaigns = studio + "/evolution/campaigns"
    check(not call(campaigns, token=env.token), "campaign existed before subscriber review")
    inventory = Inventory(env, model, private)
    inventory.review_inbox(app["app_id"], headers, wrong_copy=WRONG, expected_reply=stock.REPLY)

    def ready():
        rows = call(campaigns, token=env.token)
        check(len(rows) <= 1, "duplicate review opened another campaign")
        if rows and rows[0]["rollout_status"] not in ("QUEUED", "RUNNING"):
            return rows[0]

    proposal = until(ready, "content-only automatic campaign", seconds=100)
    check(proposal["rollout_status"] == "PENDING_APPROVAL" and "trial" not in proposal
          and proposal["baseline_version"] == 1 and proposal["agent_suite"]["sha256"] == ref["sha256"],
          "content feedback did not create an independent proposal on the published suite")
    check_aggregate(proposal, model.architect, private, automatic=True, reason="incorrect_briefing")
    check(table_count(env.dsn, """SELECT count(*) FROM evolution_campaigns
          WHERE status='PENDING_APPROVAL' AND business_feedback_count=1
          AND policy->>'_briefing_gate'='training_content_v4'
          AND policy->'_business_feedback_reasons'='{"incorrect_briefing":1}'::jsonb""") == 1,
          "campaign did not freeze the content repair gate and its cause")
    check_repair(model, cases, proposal)
    print("Inventory copy · IM preview and retry · one review · generic text and silence rejected · corrected item pending approval", flush=True)


def run(run_job):
    version = {"system_prompt": stock.BASE, "harness_defaults": {"max_steps": 12},
               "tool_policy": {"allowed_tools": []}, "sandbox_policy": "NONE"}
    with listen(ContentModel, architect=[], trials=[], dispatches=[]) as model, evolution_stack(
            model, agent_id=stock.AGENT, agent_version=version) as env:
        scenario(env, model, run_job)


if __name__ == "__main__":
    from creator_platform import run_job
    run(run_job)
