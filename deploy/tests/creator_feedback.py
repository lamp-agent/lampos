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


def conversation_split(cases):
    """Mirror conversation-v1 for these distinct, ASCII-only order conversations."""
    def rank(row):
        turns = [" ".join(t.lower().split()) for t in (row["prompt"], *row["followups"])]
        return hashlib.sha256(json.dumps(turns, separators=(",", ":")).encode()).digest()

    ranked = sorted(cases, key=rank)
    check(len({rank(c) for c in cases}) == len(cases), "duplicate order conversation")
    n = max(1, (len(cases) + 2) // 4)
    return ranked[n:], ranked[:n]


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
        _, hidden = conversation_split(cases)
        check([row["id"] for row in hidden] == ["order-3"], "tool miss moved out of the holdout")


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
                       "false_positive", "false_negative", "incorrect_briefing")),
              "individual feedback escaped the aggregate")
    output = json.dumps([campaign, requests])
    check(not any(value in output for value in private), "customer data entered a campaign or synthesis")


def verify_order_repair(suite, env, model, orders, headers, evolution, ref, cases, run_job, compare_jobs):
    before = run_job(env, ref, 1)
    suite.check_job(before, ref, cases, 1)
    orders.check_offline()
    model.prompts.clear()
    public = env.gateway + "/v1/agent-api"
    private = {headers["X-Lamp-App-Key"], creator_tools.MARKER, suite.REPLY, "live-customer"}

    def live(identifier, confirm=False):
        actor = {**headers, "X-Lamp-User-ID": "reader-" + identifier}
        question = (f"Remember fulfillment-order-live-{identifier}. " + creator_tools.VERIFY
                    if confirm else suite.live_prompt(identifier))
        body = {"external_session_key": "room-" + identifier, "external_message_id": str(uuid.uuid4()),
                "upsert_session": True, "text": question}
        ack = call(public + "/agents/" + env.agent_id + "/messages", data=body, headers=actor)
        run = public + "/runs/" + ack["run_id"]
        room = public + "/sessions/" + ack["session_id"]
        private.update((actor["X-Lamp-User-ID"], ack["session_id"], ack["run_id"], body["external_message_id"]))
        until(lambda: call(run, headers=actor)["status"] == "COMPLETED", "live order reply")
        version = call(room, headers=actor)["agent_version"]
        replies = [r["text"] for r in call(room + "/events", headers=actor)
                   if r["role"] == "assistant" and r["modality"] == "TEXT"]
        check(replies == [creator_tools.ANSWER if confirm else suite.REPLY],
              "business response changed during lookup repair")
        if confirm:
            orders.check_delivery(env, ack, version, identifier, expect_lookup=True)
        else:
            suite.check_delivery(orders, env, ack, version, identifier)
        return version, run, actor

    def campaign(want):
        def poll():
            rows = call(evolution + "/campaigns", token=env.token)
            check(len(rows) <= 1, "feedback replay opened multiple campaigns")
            if rows:
                state = rows[0]["rollout_status"]
                check(state not in ("REJECTED", "FAILED", "ROLLED_BACK"),
                      "wrong_tool feedback failed with " + rows[0].get("reason", state))
                if state == want:
                    return rows[0]
        return until(poll, want, seconds=100)

    revision, run, actor = live("customer")
    check(revision == 1, "wrong baseline revision")
    vote(run, actor, "wrong_tool")
    proposal = campaign("PENDING_APPROVAL")
    check(proposal["agent_suite"]["sha256"] == ref["sha256"], "suite changed during admission")
    check_aggregate(proposal, model.architect, private, automatic=True, reason="wrong_tool")
    suite.check_arena(model, cases, proposal)
    orders.check_offline()
    winner = proposal["winning_version"]
    call(evolution + "/" + proposal["campaign_id"] + "/approve", data={}, token=env.token)
    seen = Counter()
    for i in range(48):
        revision, _, _ = live(f"trial-{i}")
        check(revision in (1, winner), "unexpected order trial revision")
        seen[revision] += 1
        if min(seen[1], seen[winner]) >= 2:
            break
    check(min(seen[1], seen[winner]) >= 2, "order comparison skipped one cohort")
    campaign("PROMOTED")
    check(live("after-repair")[0] == winner and live("after-confirm", confirm=True)[0] == winner,
          "promoted revision did not preserve both customer behaviors")
    after = run_job(env, ref, winner)
    suite.check_job(after, ref, cases, winner)
    orders.check_offline()
    suite.check_comparison(json.loads(compare_jobs(env, before["job_id"], after["job_id"])))
