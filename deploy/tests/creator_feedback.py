"""Black-box checks for immutable feedback and campaign-level attribution."""

from collections import Counter
import hashlib
import json
import re
import uuid

import creator_tools
from phase4_recovery import call, check, status, until


# All cases fail in each scenario. Vary which independent observations fail,
# so "a failure occurred" can never substitute for reproducing the complaint.
ALL_REASONS = ("wrong_tool", "incorrect_answer", "missed_context", "incomplete_task")
ORDER_GAPS = {
    "only_holdout_misses_tool": (("wrong_tool",), {"wrong tool calls"}),
    "only_answers_wrong": (ALL_REASONS, {"wrong tool calls", "incomplete tasks"}),
    "only_tools_wrong": (ALL_REASONS, {"incorrect final answers", "missed context"}),
}


def prepare_orders(gap, cases):
    if gap == "only_tools_wrong":
        # The ordinary v1 fixture guesses the right answer on every order.
        return
    for row in cases:
        if gap == "only_holdout_misses_tool" and row["id"] == "order-3":
            continue
        row["followups"][0] += " " + creator_tools.VERIFY
        row["answer"] = "Order verified and confirmed."
    if gap == "only_holdout_misses_tool":
        # The first of four independent conversations by conversation-v1
        # hash is hidden. Changing a case ID or priority cannot change it.
        def rank(row):
            turns = [" ".join(t.lower().split()) for t in (row["prompt"], *row["followups"])]
            return hashlib.sha256(json.dumps(turns, separators=(",", ":")).encode()).digest()
        check(min(cases, key=rank)["id"] == "order-3", "tool miss moved out of the holdout")


def check_order_gap(env, model, orders, headers, evolution, ref, cases, job, reasons, missing):
    # Establish the failure type by the independent public evaluation first.
    required = {row["id"]: creator_tools.VERIFY in row["followups"][0] for row in cases}
    check(job["suite_sha256"] == ref["sha256"] and job["agent_version"] == 1 and job["errors"] == 0
          and job["completed"] == job["failed"] == len(cases)
          and {r["id"] for r in job["cases"]} == required.keys(), "incomplete order diagnosis fixture")
    for row in job["cases"]:
        verified = required[row["id"]]
        check(row["status"] == "FAILED" and row["output"] == creator_tools.ANSWER
              and row["tool_calls_expected"] == 1 and row.get("tool_calls_observed", 0) == int(verified)
              and row.get("tool_calls_matched", 0) == int(verified)
              and row["error_code"] == ("answer_mismatch" if verified else "tool_calls_mismatch"),
              "a different failure was measured in the public order suite")
    orders.check_offline()
    model.prompts.clear()
    public = env.gateway + "/v1/agent-api"
    private = {headers["X-Lamp-App-Key"], creator_tools.MARKER, "fulfillment-order-"}
    for i, reason in enumerate(reasons):
        actor = {**headers, "X-Lamp-User-ID": "reader-" + uuid.uuid4().hex}
        room, msg = str(uuid.uuid4()), str(uuid.uuid4())
        body = {"external_session_key": room, "external_message_id": msg, "upsert_session": True,
                "text": "Confirm fulfillment-order-live-" + msg}
        ack = call(public + "/agents/" + env.agent_id + "/messages", headers=actor, data=body)
        run = public + "/runs/" + ack["run_id"]
        private.update((actor["X-Lamp-User-ID"], room, msg, ack["run_id"], ack["session_id"]))
        until(lambda: call(run, headers=actor)["status"] == "COMPLETED", "business feedback turn")
        vote(run, actor, reason)
        if i + 1 < len(reasons):
            check(not call(evolution + "/campaigns", token=env.token), "review retries met the threshold early")

    def diagnosis():
        rows = call(evolution + "/campaigns", token=env.token)
        check(len(rows) <= 1, "feedback retries opened duplicate campaigns")
        if rows and rows[0]["rollout_status"] not in ("QUEUED", "RUNNING"):
            return rows[0]

    result = until(diagnosis, "unreproduced business feedback", seconds=60)
    orders.check_offline()
    # The independent evaluation job above cannot stand in for this Arena
    # baseline. Count all three first-turn attempts per distinct order again.
    first = Counter(order for text, _ in model.prompts if "Confirm this order now." not in text
                    for order in re.findall(r"fulfillment-order-(\d+)", text))
    check(first == {row["id"].split("-")[1]: 3 for row in cases}, "incomplete Arena baseline")
    check(result["rollout_status"] == "REJECTED" and result["baseline_version"] == 1
          and result["reason"] == "business_feedback_not_reproduced"
          and result["agent_suite"]["sha256"] == ref["sha256"]
          and result["business_feedback_count"] == len(reasons)
          and result["business_feedback_reasons"] == dict(Counter(reasons))
          and not result.get("candidates") and not model.architect,
          "unrelated training failures authorized synthesis or lost feedback attribution")
    summary = result["diagnosis_summary"]
    marker = re.match(r"Baseline v1 did not reproduce (.+?) in the training cases\.", summary)
    check(marker and set(marker[1].split(", ")) == missing and "Publish a new suite" in summary
          and not any(v in json.dumps(result) for v in private), "wrong diagnosis or private data in response")
    print("Order feedback · " + ", ".join(sorted(missing)) + " not reproduced · 0 proposals", flush=True)


def vote(run, headers, reason=None):
    """A retry may omit the original reason, but cannot replace or add one."""
    url = run + "/feedback"
    legacy = {"rating": "negative"}
    payload = {**legacy, "reason": reason} if reason else legacy
    stranger = {**headers, "X-Lamp-User-ID": "different-user"}
    check(status(url, headers=stranger, data={**legacy, "reason": "missed_context"}) in (403, 404),
          "a different end user voted on the run")
    for body in (payload, payload, legacy):
        check(status(url, headers=headers, data=body) == 204, "negative feedback or replay failed")
    conflict = "incomplete_task" if reason != "incomplete_task" else "slow_response"
    check(status(url, headers=headers, data={**legacy, "reason": conflict}) == 409,
          "an explicit retry changed the initial reason")
    check(status(url, headers=headers, data=payload) == 204, "conflict changed the initial vote")


def check_aggregate(campaign, requests, private, *, automatic=False, reason=None):
    # The HTTP response and the actual OpenAI request are independent surfaces.
    # Compare exact categories so the failed cohort's vote, a rejected caller or
    # an unclassified legacy vote cannot silently become a training signal.
    def attributed(record):
        if type(record.get("business_feedback_count")) is not int or record["business_feedback_count"] != int(automatic):
            return False
        if reason is None:
            return "business_feedback_reasons" not in record
        counts = record.get("business_feedback_reasons")
        return counts == {reason: 1} and type(counts[reason]) is int

    check(attributed(campaign),
          "campaign attributed feedback to the wrong audience, category or release")
    check(requests, "no architect invocation for the campaign")
    for request in requests:
        messages = json.loads(request)
        check(messages[-1]["role"] == "user", "architect input missing")
        evidence = json.loads(messages[-1]["content"])
        check(attributed(evidence) if automatic else
              "business_feedback_count" not in evidence and "business_feedback_reasons" not in evidence,
              "architect did not receive the campaign's category counts")
        evidence.pop("business_feedback_reasons", None)
        remaining = json.dumps(evidence)
        check(not any(label in remaining for label in
                      ("slow_response", "incomplete_task", "missed_context", "incorrect_answer", "wrong_tool",
                       "false_positive", "false_negative")),
              "individual feedback escaped the aggregate")
    output = json.dumps([campaign, requests])
    check(not any(value in output for value in private), "customer data entered a campaign or synthesis")
