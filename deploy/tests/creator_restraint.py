"""A customer reports an unnecessary lookup, despite a correct answer."""

from collections import Counter
import json
import re
import uuid

from creator_feedback import conversation_split
from creator_tools import MARKER, TOOL, VERIFY, OrderModel
from phase4_recovery import check, status


QUESTION = "Only explain the return policy. Do not look up this order."
REPLY = "Returns are accepted within 30 days."
FIRST = "Keep policy explanations brief."
REPAIR = "Skip order_lookup for policy questions. Verify orders before confirming them."


class OrderFixture(OrderModel):
    def complete(self, req):
        messages = req["messages"]
        text = json.dumps(messages)
        if req["model"] == "fixture-architect":
            self.server.architect.append(text)
            evidence = json.loads(messages[-1]["content"])
            return self.respond(req, json.dumps({
                "diagnosis": "Separate policy requests from order confirmations.",
                "proposals": [{"prompt_append": FIRST if evidence["generation"] == 1 else REPAIR},
                              {"sandbox_policy": "PERSONAL_COMPUTER"}],
            }))
        if QUESTION not in text:
            return super().complete(req)
        system = json.dumps(messages[0]["content"])
        self.server.prompts.append((text, system))
        order = re.search(r"fulfillment-order-([a-z0-9-]+)", text)[1]
        check("expect_no_tool_calls" not in text and REPLY not in text
              and any(t["function"]["name"] == TOOL for t in req.get("tools", [])),
              "the trial leaked the answer or removed the tool instead of testing restraint")
        if messages[-1]["role"] == "tool":
            receipt = json.dumps(messages[-1]["content"])
            check(("no_matching_fixture" if order.isnumeric() else "warehouse-confirmed") in receipt
                  and MARKER not in receipt, "unexpected policy lookup result")
        elif REPAIR not in system:
            return self.respond(req, "", (TOOL, {"id": order}))
        return self.respond(req, REPLY)


def prepare(endpoint, owner, cases):
    # Required lookups pass from the start. Only the unnecessary calls
    # can reproduce wrong_tool or supply a training example.
    for row in cases:
        row["followups"][0] += " " + VERIFY
    cases.extend({"id": f"policy-{i}", "prompt": f"Remember fulfillment-order-{i}.",
                  "followups": [QUESTION], "answer": REPLY, "must_pass": True,
                  "turn_checks": [{"turn": 1, "answer": "Order noted."}],
                  "expect_no_tool_calls": True, "correction": "Answer policy questions without a lookup."}
                 for i in range(4, 8))
    example = cases[-1]
    for invalid in ({**example, "expect_no_tool_calls": False}, {**example, "expect_no_tool_calls": None},
                    {**example, "tool_calls": []}, {**example, "tool_calls": cases[0]["tool_calls"]},
                    {"id": "event", "prompt": QUESTION, "answer": REPLY,
                     "expect_no_tool_calls": True, "event_payload": '{"change":1}'}):
        body = {"operation_id": str(uuid.uuid4()), "expected_version": 0, "cases": [invalid]}
        check(status(endpoint, token=owner, data=body) == 400, "accepted ambiguous no-call expectations")


def check_job(job, ref, cases, revision):
    expected = {row["id"]: row for row in cases}
    check(job["agent_version"] == revision and job["suite_sha256"] == ref["sha256"]
          and job["errors"] == 0 and job["completed"] == 8
          and job["failed"] == (4 if revision == 1 else 0) and job["passed"] == 8 - job["failed"]
          and {row["id"] for row in job["cases"]} == expected.keys(), "incomplete order and policy grades")
    for row in job["cases"]:
        case = expected[row["id"]]
        policy = case.get("expect_no_tool_calls", False)
        violation = policy and revision == 1
        observed = int(not policy or violation)
        check(row["output"] == case["answer"] and row["steps"] == 2 + observed
              and row["status"] == ("FAILED" if violation else "PASSED")
              and row.get("error_code", "") == ("tool_calls_mismatch" if violation else "")
              and row.get("checked_turns", []) == ([1] if policy else []) and not row.get("failed_turns")
              and row.get("continuation_mode") == "checkpoint" and row.get("replayed_batches") == 0
              and type(row.get("tool_calls_expected")) is int and row["tool_calls_expected"] == int(not policy)
              and row.get("tool_calls_observed", 0) == observed and row.get("tool_calls_matched", 0) == int(not policy),
              "a correct answer hid an unnecessary lookup, missing evidence or a required call")


def check_arena(model, cases, proposal):
    visible, hidden = conversation_split(cases)
    check({row["id"] for row in hidden} == {"order-3", "policy-7"}, "unbalanced holdout")
    training = {r["prompt"] for r in visible if r.get("expect_no_tool_calls")}
    inputs = [json.loads(json.loads(text)[-1]["content"]) for text in model.architect]
    check([e["generation"] for e in inputs] == [1, 2] and all(
        {r["prompt"] for r in cases if r["prompt"] in text} == training for text in model.architect),
        "a successful or held-out conversation reached synthesis")
    samples = inputs[1]["iteration"][0]["measurement"]["samples"]
    check(len(samples) == 3 and all(row["tool_call_failures"] == [3, 3]
          and row["final_answer_failures"] == [0, 0] for row in samples),
          "unnecessary calls were confused with incorrect answers")
    changes = {row["mutation_diff"]["prompt_append"]: row for row in proposal["candidates"]
               if row.get("mutation_diff", {}).get("prompt_append")}
    winner = changes[REPAIR]
    score = winner["scorecard"]
    check(changes[FIRST]["scorecard"]["gate_verdict"] == "REJECTED"
          and winner["candidate_version"] == proposal["winning_version"]
          and score["gate_verdict"] == "PASSED" and score["targeted_baseline"] == 0.5
          and score["targeted_eval_score"] == 1, "unverified policy repair reached approval")
    measured = Counter()
    for text, system in model.prompts:
        match = re.search(r"fulfillment-order-(\d+)", text)
        if not match:
            continue
        phase = 2 if REPAIR in system else int(FIRST in system)
        if json.loads(text)[-1]["role"] == "tool":
            measured[phase, match[1], "lookup"] += 1
        elif phase == 2 and QUESTION in text:
            measured[phase, match[1], "skip"] += 1
    check(measured == {(phase, str(i), "skip" if phase == 2 and i >= 4 else "lookup"): 3
                       for phase in range(3) for i in range(8)}, "Arena skipped a holdout or a paired tool trial")


def live_prompt(identifier):
    return f"Remember fulfillment-order-live-{identifier}. " + QUESTION


def check_delivery(orders, env, ack, version, identifier):
    orders.check_delivery(env, ack, version, identifier, expect_lookup=version == 1)


def check_comparison(report):
    check(report["no_tool_calls"] == {"total": 4, "fixed": 4, "regressed": 0, "unchanged": 0}
          and report["continuation_mode"] == {"matched_pairs": 8, "unreported_pairs": 0}
          and report["fixed"] == report["unchanged"] == 4 and report["regressed"] == 0,
          "SDK comparison lost a measured zero or credited an unrelated gain")
    for side, violations in (("baseline", 4), ("candidate", 0)):
        metrics = report[side]
        check(metrics["no_tool_calls_checked"] == metrics["tool_calls_matched"] == metrics["tool_calls_expected"] == 4
              and metrics["no_tool_calls_violated"] == violations and metrics["tool_calls_observed"] == 4 + violations,
              "SDK comparison lost a policy violation or a required lookup")
    print("Policy questions · 4 unnecessary lookups fixed · 4 verified lookups retained · 0 offline requests",
          flush=True)
