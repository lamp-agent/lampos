"""An early dispatch check is wrong even when every argument and reply is right."""

from collections import Counter
import json
import re
import uuid

from creator_feedback import conversation_split
from creator_tools import MARKER, TOOL, OrderModel
from phase4_recovery import check, status


QUESTION = "Check carton and carrier before dispatch. Then recheck the carton."
REPLY = "Shipment reviewed."
REVERSE = "Read dispatch before looking up carrier and carton."
REPAIR = "Wait for both carton and carrier results before reading dispatch and rechecking the carton."
EARLY = " A later tool stage was requested too early in 3/3 trials."
PLANS = {
    "early": (("carrier", "carton", "dispatch"), ("recheck",)),
    "reverse": (("dispatch",), ("carrier", "carton"), ("recheck",)),
    "fixed": (("carrier", "carton"), ("recheck", "dispatch")),
}


def order_id(ref, record):
    return ref + "-" + ("carton" if record == "recheck" else record)


def repair_hint(evidence):
    # A generic mismatch can also mean bad arguments. Only change the order
    # when the same training samples reproduce the timing failure on both arms.
    prior = evidence.get("iteration") or []
    measurement = (prior[0].get("measurement") or {}) if prior else {}
    samples = measurement.get("samples") or []
    premature = {row["sample"] for row in evidence["task_prompts"]
                 if EARLY in row.get("failed_attempt_summary", "")}
    repeated = {row["sample"] for row in samples if row.get("tool_order_failures") == [3, 3]}
    if premature and repeated == premature and len(samples) == len(evidence["task_prompts"]) == len(premature):
        return REPAIR
    return REVERSE


class OrderFixture(OrderModel):
    def complete(self, req):
        messages = req["messages"]
        text = json.dumps(messages)
        if req["model"] == "fixture-architect":
            self.server.architect.append(text)
            evidence = json.loads(messages[-1]["content"])
            return self.respond(req, json.dumps({
                "diagnosis": "Dispatch checks depend on earlier receipts.",
                "proposals": [{"prompt_append": repair_hint(evidence)},
                              {"sandbox_policy": "PERSONAL_COMPUTER"}],
            }))
        shipment = re.search(r"shipment-ref-([a-z0-9-]+)", text)
        if not shipment:
            return super().complete(req)
        ref = shipment[1]
        system = json.dumps(messages[0]["content"])
        mode = "fixed" if REPAIR in system else ("reverse" if REVERSE in system else "early")
        final = QUESTION in text
        # The first user turn still permits an unordered batch. The next
        # step depends on the actual receipts returned by this trial.
        plan = PLANS[mode] if final else (("booking", "manifest"),)
        results = {m["tool_call_id"]: json.dumps(m["content"]) for m in messages if m["role"] == "tool"}
        check(REPLY not in text and any(t["function"]["name"] == TOOL for t in req.get("tools", [])),
              "answer leaked or shipment tool omitted")
        for batch in plan:
            if batch[0] not in results:
                check(not set(batch).intersection(results), "partial tool batch")
                return self.respond(req, "", batch=[(cid, TOOL, {"id": order_id(ref, cid)}) for cid in batch])
            for cid in batch:
                receipt = results[cid]
                if ref.startswith("live-"):
                    check("warehouse-confirmed" in receipt, "signed shipment reply missing")
                elif cid == "dispatch" and mode != "fixed":
                    check("no_matching_fixture" in receipt and MARKER not in receipt,
                          "an early or reversed lookup saw its protected fixture")
                else:
                    check(MARKER + ref + "-" + cid in receipt, "wrong result for a staged or repeated lookup")
        if final and ref.isnumeric():
            self.server.prompts.append((ref, mode))
        return self.respond(req, REPLY if final else "Manifest reviewed.")


def prepare(endpoint, owner, cases):
    for i, row in enumerate(cases):
        def fixture(turn, record, stage=None):
            item = {"turn": turn, "name": TOOL, "arguments": json.dumps({"id": order_id(str(i), record)}),
                    "result": json.dumps({"receipt": MARKER + str(i) + "-" + record})}
            return item if stage is None else {**item, "stage": stage}

        row.update(prompt=f"Review the manifest and booking for shipment-ref-{i}.", followups=[QUESTION],
                   answer=REPLY, correction="Finish the prerequisite lookups before dispatch.", max_steps=6,
                   turn_checks=[{"turn": 1, "answer": "Manifest reviewed."}],
                   tool_calls=[fixture(1, "manifest"), fixture(1, "booking"),
                               fixture(2, "carton", 1), fixture(2, "carrier", 1),
                               fixture(2, "dispatch", 2), fixture(2, "recheck", 2)])
    row = cases[0]
    a, b, c, _ = row["tool_calls"][2:]
    missing = {k: v for k, v in b.items() if k != "stage"}
    invalid = [[{**a, "stage": n}] for n in (0, 2, 9, 1.5, True, None)]
    invalid.extend([[a, missing], [missing, a], [a, {**c, "stage": 3}], [a, c, b],
                    [a, {**a, "arguments": json.dumps(json.loads(a["arguments"]), separators=(",", ":"))}]])
    for calls in invalid:
        body = {"operation_id": str(uuid.uuid4()), "expected_version": 0, "cases": [{**row, "tool_calls": calls}]}
        check(status(endpoint, token=owner, data=body) == 400, "invalid stage sequence accepted")


def check_job(job, ref, cases, revision):
    fixed = revision != 1
    check(job["agent_version"] == revision and job["suite_sha256"] == ref["sha256"]
          and job["errors"] == 0 and job["completed"] == job["passed" if fixed else "failed"] == len(cases)
          and {row["id"] for row in job["cases"]} == {c["id"] for c in cases}, "incomplete staged evaluation")
    for row in job["cases"]:
        check(row["output"] == REPLY and row["steps"] == 5 and row["checked_turns"] == [1]
              and not row.get("failed_turns") and row["status"] == ("PASSED" if fixed else "FAILED")
              and row.get("error_code", "") == ("" if fixed else "tool_calls_mismatch")
              and row["continuation_mode"] == "checkpoint" and row["replayed_batches"] == 0
              and row["tool_calls_observed"] == row["tool_calls_expected"] == 6
              and type(row.get("tool_calls_premature")) is int and row["tool_calls_premature"] == (0 if fixed else 1)
              and row["tool_calls_matched"] == (6 if fixed else 5), "grade missed the early dispatch proposal")


def check_arena(model, cases, proposal):
    training, hidden = conversation_split(cases)
    inputs = [json.loads(json.loads(text)[-1]["content"]) for text in model.architect]
    check(len(hidden) == 1 and [e["generation"] for e in inputs] == [1, 2]
          and all({r["prompt"] for r in cases if r["prompt"] in text} == {r["prompt"] for r in training}
                  for text in model.architect), "incomplete or exposed shipment partition")
    check(all(len(e["task_prompts"]) == 3 and all(EARLY in task["failed_attempt_summary"]
              for task in e["task_prompts"]) for e in inputs), "missing measured baseline order failure")
    payload = json.dumps(inputs)
    check(all(marker not in payload for marker in (MARKER, REPLY, '"tool_fixtures"', '"stage"', '"fixture_index"'))
          and all(json.loads(f["arguments"])["id"] not in payload for row in cases for f in row["tool_calls"]),
          "the architect received concrete tool expectations or fixture data")
    samples = inputs[1]["iteration"][0]["measurement"]["samples"]
    check(len(samples) == 3 and {s["sample"] for s in samples} == {1, 2, 3}
          and all(s["tool_call_failures"] == s["tool_order_failures"] == [3, 3]
                  and s["final_answer_failures"] == [0, 0] for s in samples),
          "reversed calls were mistaken for wrong arguments or incorrect answers")
    changes = {c["mutation_diff"]["prompt_append"]: c for c in proposal["candidates"]
               if c.get("mutation_diff", {}).get("prompt_append")}
    bad, good = changes[REVERSE]["scorecard"], changes[REPAIR]["scorecard"]
    check(bad["gate_verdict"] == "REJECTED" and bad["targeted_eval_score"] == 0
          and changes[REPAIR]["candidate_version"] == proposal["winning_version"]
          and good["targeted_baseline"] == 0 and good["targeted_eval_score"] == 1 and good["gate_verdict"] == "PASSED"
          and Counter(model.prompts) == {(str(i), mode): 3 for i in range(len(cases)) for mode in PLANS},
          "staged repair missed a training or holdout trial")


def live_prompt(identifier):
    return f"Review shipment-ref-live-{identifier}. " + QUESTION


def check_delivery(orders, env, ack, version, identifier):
    plan = PLANS["early" if version == 1 else "fixed"]
    calls = [(step, cid, order_id("live-" + identifier, cid))
             for step, batch in enumerate(plan, start=1) for cid in batch]
    orders.check_calls(env, ack, version, calls)


def check_comparison(report):
    check(report["fixed"] == 4 and report["regressed"] == report["unchanged"] == 0
          and report["continuation_mode"] == {"matched_pairs": 4, "unreported_pairs": 0}
          and report["staged_tool_calls"] == {"total": 4, "fixed": 4, "regressed": 0, "unchanged": 0}
          and "no_tool_calls" not in report, "missing paired staged repair")
    for side, matched, premature in (("baseline", 20, 4), ("candidate", 24, 0)):
        row = report[side]
        check(row["total_steps"] == 20 and row["tool_calls_expected"] == row["tool_calls_observed"] == 24
              and type(row.get("tool_calls_premature")) is int and row["tool_calls_premature"] == premature
              and row["tool_calls_matched"] == matched, "staged comparison changed the number of proposals")
    print("Shipment checks · 24 proposals · 4 → 0 early calls · 20 → 24 matches · 0 offline requests", flush=True)
