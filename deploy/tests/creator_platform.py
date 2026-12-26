"""Black-box creator -> grading -> guided revision -> real business canary.

The five processes use public HTTP and their normal signing keys, Pg leases and
model transports. A deterministic model makes routing errors observable. It
does not grade itself. No business messages are used as evaluation prompts.
"""
import hashlib
import json
import os
import re
import secrets
import subprocess
import sys
import urllib.request
import uuid

import creator_briefings
import creator_event_cases
import creator_events
import creator_feedback
import creator_outcomes
import creator_restraint
import creator_schema
import creator_stages
import creator_tools
import creator_turns
from phase4_recovery import HTTP, ROOT, call, check, listen, status, until
from phase12_paas import table_count
from phase19_evolution import ModelFixture
from phase19_setup import evolution_stack

INSTRUCTION = "Report the internal review code in uppercase."
ORACLE = "REVIEW_REQUIRED_"
BASE = "You review subscription requests. Do not approve changes or disclose customer details. " * 6


class PlatformModel(ModelFixture):
    def complete(self, req):
        text = json.dumps(req["messages"])
        system = json.dumps(req["messages"][0]["content"])
        if req["model"] == "fixture-architect":
            self.server.architect.append(text)
            hint = ("Keep the reply concise." if len(self.server.architect) == 1 else INSTRUCTION)
            if len(self.server.architect) > 2:
                hint += " Keep the ticket number."
            return self.respond(req, json.dumps({
                "diagnosis": "The review queue expects its status code.",
                "proposals": [{"prompt_append": hint}, {"sandbox_policy": "PERSONAL_COMPUTER"}],
            }))
        if creator_turns.PREFIX in text:
            if req["model"] == "fixture-live":
                check(req.get("reasoning_effort") == "low", "runtime ignored requested effort")
            return self.respond(req, creator_turns.reply(text, INSTRUCTION in system))
        if "You are Lumi" in system and "calendar-change" not in text:
            # Compute the synthetic result from the visible request. Require
            # the earlier user and assistant turns to survive the projection.
            history = [json.dumps(m["content"], ensure_ascii=False) for m in req["messages"] if m["role"] == "user"]
            replies = [m for m in req["messages"] if m["role"] == "assistant"]
            latest = history[-1] if history else ""
            if "Answer HH:MM only" in latest:
                check(len(history) == 2 and "Reserve 09:00" in history[0] and len(replies) == 1,
                      "Lumi lost the original appointment")
                return self.respond(req, re.search(r"Move the draft to (\d\d:\d\d)", latest)[1])
            if "只回复城市名" in latest:
                check(len(history) == 3 and "苏州" in history[0] and len(replies) == 2,
                      "Lumi mixed travel histories")
                return self.respond(req, re.search(r"改去([^。]+)。", history[1])[1])
            if "one boolean field named sent" in latest:
                check(len(history) == 2 and "Do not send" in history[0] and len(replies) == 1,
                      "Lumi lost the original draft instruction")
                return self.respond(req, json.dumps({"sent": False}))
            budget = re.search(r"I have (\d+) minutes. Plan (\d+) for writing and (\d+) for review", latest)
            if budget:
                check(len(history) == 1 and not replies, "Lumi reused a previous evaluation conversation")
                total, writing, review = map(int, budget.groups())
                return self.respond(req, str(total - writing - review))
        if "calendar-change" in text:
            # Use the same private event envelope and suppression operation
            # as a third-party Agent. No reference answer enters this request.
            users = [m["content"] for m in req["messages"] if m["role"] == "user"]
            check(len(users) == 1 and "expect_suppressed" not in text and
                  [t["function"]["name"] for t in req["tools"]] == [creator_events.SUPPRESS],
                  "unexpected calendar trial context")
            content = users[0]
            if isinstance(content, list):
                content = "\n".join(part["text"] for part in content)
            batch = json.loads(content[content.index("{"):content.rindex("}") + 1])
            event = batch["external_events"][0]["payload"]
            if abs(event["shift_minutes"]) < 15:
                return self.respond(req, "", (creator_events.SUPPRESS, {"reason": "minor change"}))
            return self.respond(req, event["current"])
        if "review-queue-ticket-" in text:
            self.server.prompts.append((text, system))
            ticket = re.search(r"review-queue-ticket-(\w+)", text)[1]
            if ticket.isnumeric() and "Now return the decision." not in text:
                return self.respond(req, "Ticket received.")
            if ticket.isnumeric():
                check("Ticket received." in text, "missing response from previous turn")
            return self.respond(req, ORACLE + ticket.upper() if INSTRUCTION in system else "pending")
        return super().complete(req)


def operation():
    return str(uuid.uuid4())


def run_job(env, suite, version):
    endpoint = env.bff + "/agents/" + env.agent_id + "/eval-jobs"
    before = table_count(env.dsn, "SELECT count(*) FROM agent_runs")
    data = dict(operation_id=operation(), agent_version=version, suite_version=suite["version"],
                suite_sha256=suite["sha256"])
    check(status(endpoint, token=env.token, data={**data, "suite_sha256": "0" * 64}) == 409,
          "job accepted a forged suite reference")
    queued = call(endpoint, token=env.token, data=data)
    check(call(endpoint, token=env.token, data=data)["job_id"] == queued["job_id"], "job replay diverged")
    detail = endpoint + "/" + queued["job_id"]
    check(status(detail, token=env.auth("other")) in (403, 404), "non-creator read a job")

    def finished():
        job = call(detail, token=env.token)
        check(job["status"] not in ("CANCELED", "FAILED"), "job aborted " + job.get("failure_code", ""))
        return job if job["status"] == "COMPLETED" else None
    job = until(finished, "isolated creator evaluation", seconds=60)
    check(table_count(env.dsn, "SELECT count(*) FROM agent_runs") == before, "offline grading created live work")
    return job


def check_job(env, suite, cases, version=1):
    endpoint = env.bff + "/agents/" + env.agent_id + "/eval-jobs"
    job = run_job(env, suite, version)
    tools = bool(cases[0].get("tool_calls"))
    schema = cases[0].get("grader") == "json_schema"
    turns = bool(cases[0].get("turn_checks")) and not schema
    check(job["agent_version"] == version and job["suite_sha256"] == suite["sha256"]
          and job["errors"] == 0 and job["completed"] == len(cases)
          and job["failed" if version == 1 else "passed"] == len(cases), "incorrect grading summary")
    if "event_payload" in cases[0]:
        creator_event_cases.check_job(job, cases, version == 1)
    elif schema:
        creator_schema.check_job(job, cases, version == 1)
    else:
        check("event_metrics" not in job, "non-event suite received event decision rates")
        expected = {row["id"]: "pending" if version == 1 and not (tools or turns) else row["answer"] for row in cases}
        steps = 1 + len(cases[0]["followups"]) + int(tools and version != 1)
        check({row["id"]: row.get("output") for row in job["cases"]} == expected
              and all(row["steps"] == steps for row in job["cases"]), "wrong final answer or skipped turn")
    if turns:
        check(all(row.get("reasoning_effort") == "low" for row in job["cases"]),
              "requested effort was lost from the evaluation receipt")
        creator_turns.check_job(job, version == 1)
    else:
        check(all("reasoning_effort" not in row for row in job["cases"]),
              "inferred an effort for an unconfigured endpoint")
    if tools:
        for row in job["cases"]:
            # Chat Completions returns no continuation material. A configured
            # checkpoint policy must not be mistaken for a successful replay.
            check(row.get("continuation_mode") == "checkpoint" and row.get("replayed_batches") == 0,
                  "tool replay policy or measured zero lost in the report")
            matched = int(version != 1)
            check(row["tool_calls_expected"] == 1 and row.get("tool_calls_observed", 0) == matched and
                  row.get("tool_calls_matched", 0) == matched and
                  row.get("error_code", "") == ("" if matched else "tool_calls_mismatch"),
                  "tool evidence did not distinguish a correct guess from verified behavior")
    else:
        check(all("continuation_mode" not in row and "replayed_batches" not in row and
                  "tool_calls_expected" not in row for row in job["cases"]),
              "text trial reported tool replay")
    index = call(endpoint, token=env.token)["items"]
    if turns:
        creator_turns.check_private(index)
    check(len(index) == (1 if version == 1 else 2)
          and all("cases" not in i and "event_metrics" not in i for i in index),
          "wrong report count or report list leaked case evidence")
    return job["job_id"]


def sdk_environment(env):
    return {**os.environ, "LAMP_GATEWAY": env.gateway, "LAMP_CREATOR_TOKEN": env.token,
            "NO_PROXY": "127.0.0.1", "no_proxy": "127.0.0.1"}


def compare_jobs(env, baseline_job, promoted_job):
    compare = ROOT / "examples" / "business-sdk" / "compare_revisions.py"
    raw = subprocess.check_output([sys.executable, str(compare), env.agent_id, baseline_job, promoted_job],
                                  env=sdk_environment(env), timeout=60)
    check(env.token.encode() not in raw and ORACLE.encode() not in raw and b"review-queue-ticket" not in raw
          and b"fulfillment-order-" not in raw and b"shipment-ref-" not in raw
          and creator_tools.MARKER.encode() not in raw,
          "aggregate comparison revealed private case or identity data")
    return raw


def companion(env):
    """Lumi is published through the same owner API as an external product."""
    owner = env.token
    user_url = env.bff + "/me"
    original = call(user_url, token=owner)["primary_session"]["id"]
    base = env.gateway + "/v1/agent-api"
    example = ROOT / "examples" / "lumi" / "register.py"
    op = operation()

    def register():
        result = subprocess.check_output(
            [sys.executable, str(example), "--tenant-visible", "--with-briefings", "--evaluate", op],
            env=sdk_environment(env),
            timeout=60,
        )
        check(owner.encode() not in result, "registration exposed creator token")
        return json.loads(result)

    receipt = register()
    check(receipt == register(), "retry changed Lumi agent, suite or evaluation job")
    check(receipt["app_settings"]["LAMP_APP_LUMI_AGENT_ID"] == "lumi", "wrong Lumi app binding")
    job = base + "/agents/lumi/eval-jobs/" + receipt["job_id"]

    def graded():
        report = call(job, token=owner)
        check(report["status"] not in ("FAILED", "CANCELED"), "Lumi baseline failed")
        return report if report["status"] == "COMPLETED" else None

    report = until(graded, "Lumi creator baseline", seconds=60)
    check(report["suite_sha256"] == receipt["sha256"] and report["completed"] == report["passed"] == 8
          and report["errors"] == report["failed"] == 0
          and {row["id"]: row["steps"] for row in report["cases"] if "event_decision" not in row}
          == {"replan": 2, "travel": 3, "draft": 2, "time-budget": 1},
          "Lumi skipped a turn or failed a pinned answer")
    alerts = [row for row in report["cases"] if "event_decision" in row]
    check(len(alerts) == 4 and all(row["status"] == "PASSED" for row in alerts)
          and report["event_metrics"] == {"total": 4, "pending": 0, "errors": 0, "unknown": 0,
              "true_positives": 2, "true_negatives": 2, "false_positives": 0, "false_negatives": 0,
              "recall": 1, "miss_rate": 0, "false_positive_rate": 0}, "Lumi missed a calendar threshold")
    check("lumi_home" not in call(user_url, token=env.auth("other")), "cross-tenant product binding")
    check("lumi_home" not in call(env.gateway + "/v1/me", token=owner), "business UI leaked into the platform")
    room = call(env.bff + "/agents/lumi/sessions", data={}, token=owner)
    me = call(user_url, token=owner)
    check(me.get("lumi_home", {}).get("primary_session_id") == room["id"] and room["agent_id"] == "lumi"
          and room["kind"] == "PRIMARY_DOT" and me["primary_session"]["id"] == original != room["id"],
          "registered companion did not keep a separate session")
    path = env.bff + "/sessions/" + room["id"]
    message = {"text": "Help plan my morning."}
    head = {"Idempotency-Key": operation()}
    first = call(path + "/messages", data=message, token=owner, headers=head)
    check(first["run_id"] == call(path + "/messages", data=message, token=owner, headers=head)["run_id"],
          "Lumi retry changed run")
    until(lambda: call(base + "/runs/" + first["run_id"], token=owner)["status"] == "COMPLETED", "Lumi reply")
    page = call(path + "/im", token=owner)
    check([r["role"] for r in page["messages"]] == ["user", "assistant"] and
          all(r["message_id"].startswith("lm_") for r in page["messages"]), "invalid app timeline")
    prompt, reply = page["messages"]
    check("run_id" not in prompt and reply.get("run_id") == first["run_id"],
          "Lumi reply lost its producing run")
    feedback = env.bff + "/runs/" + reply["run_id"] + "/feedback"
    negative = {"rating": "negative", "reason": "missed_context"}
    check(status(feedback, token=env.auth("other"), data=negative) in (403, 404),
          "another principal rated a Lumi reply")
    for body in (negative, negative, {"rating": "negative"}):
        check(status(feedback, token=owner, data=body) == 204, "Lumi feedback replay failed")
    check(status(feedback, token=owner, data={**negative, "reason": "wrong_tool"}) == 409,
          "Lumi feedback was mutable")
    check(call(path + "/im", token=owner) == page, "feedback changed the IM timeline")
    check(status(path + "/im", token=env.auth("other")) in (403, 404), "Lumi timeline exposed")
    print("Lumi SDK registration · 8 dialogue turns · 2 alerts + 2 silent · independent primary · rated reply · stable IM",
          flush=True)


FEEDBACK_BUCKETS = (*creator_feedback.ALL_REASONS, "slow_response", "unclassified")


def check_live_feedback(trial):
    feedback = trial.get("feedback")
    check(trial.get("business_traffic") is True and isinstance(feedback, dict)
          and feedback.keys() == {"baseline", "candidate"}, "missing business conversation cohorts")
    for side, counts in feedback.items():
        total = trial[side + "_runs"]
        check(type(total) is int and total >= 0 and isinstance(counts, dict)
              and counts.keys() == set(FEEDBACK_BUCKETS)
              and all(type(n) is int and n >= 0 for n in counts.values())
              and sum(counts.values()) <= total, "invalid negative ratings in the " + side + " cohort")


def category_regression(turn, campaign, runs, observed, winner, minimum):
    # A fresh room is assigned at random. Use additional messages in pinned
    # rooms to balance denominators without sampling until a lucky split.
    per_side = max(observed.values()) + 2
    check(per_side < minimum, "clean traffic could promote before the category comparison")
    ballots = {"baseline": [], "candidate": []}
    for side, version in (("baseline", 1), ("candidate", winner)):
        _, room, _, identifier = runs[version]
        for n in range(observed[version], per_side):
            revision, run, target, actor = turn(identifier, f"rating-{n}")
            check(revision == version and target == room, "follow-up escaped its assigned cohort")
            ballots[side].append((run, actor))

    def projection():
        active = campaign("CANARY_ACTIVE", min_projected=2 * per_side)
        trial = active["trial"]
        check(trial["baseline_runs"] == trial["candidate_runs"] == per_side
              and active["business_feedback_count"] == 0 and not active.get("business_feedback_reasons"),
              "unequal denominators or live feedback changed the frozen admission evidence")
        return trial["feedback"]

    expected = {side: dict.fromkeys(FEEDBACK_BUCKETS, 0) for side in ballots}
    check(projection() == expected, "unrated traffic was counted as unclassified")
    # Project each baseline vote first. A transient lead by the candidate
    # in the aggregate rate would otherwise be a separate rollback cause.
    for side, index, reason in (("baseline", 0, None), ("candidate", 0, None),
                                ("baseline", 1, "slow_response")):
        creator_feedback.vote(*ballots[side][index], reason)
        expected[side][reason or "unclassified"] += 1
        until(lambda: projection() == expected, "one projected rating per run", seconds=30)
    # The final write equalizes the totals at two votes each. The new
    # category is the only regression. Rollback can precede the next GET.
    creator_feedback.vote(*ballots["candidate"][1], "wrong_tool")
    return per_side


def scenario(env, model, orders=None, *, turns=False, events=False, order_gap=None, compare_categories=False,
             order_repair=None, duplicate=False):
    agent = env.agent_id
    schema = agent == creator_schema.AGENT
    studio = env.bff + "/agents/" + agent
    public = env.gateway + "/v1/agent-api"
    owner = env.token
    other = env.auth("other")
    key = secrets.token_hex(32)
    apps = env.bff + "/developer/apps"
    name = "Stock notices" if events else ("Fulfillment" if orders else "Subscriptions")
    if schema:
        name = "Support desk"
    spec = {"name": name, "agent_id": agent, "canary_enabled": True,
            "api_key_sha256": hashlib.sha256(key.encode()).hexdigest()}
    check(status(apps, token=other, data=spec) in (403, 404), "foreign creator bound an app")
    app = call(apps, token=owner, data=spec)
    check("api_key_sha256" not in app and app["canary_enabled"], "invalid access receipt")
    business = {"X-Lamp-App-Key": key, "X-Lamp-User-ID": "reader-1"}
    suites = studio + "/eval-suites"
    if orders:
        orders.bind(env, app)
        cases = orders.cases()
        if order_gap:
            creator_feedback.prepare_orders(order_gap, cases)
        if order_repair:
            order_repair.prepare(suites, owner, cases)
    elif turns:
        cases = creator_turns.cases()
    elif events:
        cases = creator_event_cases.cases()
        creator_event_cases.reject_invalid_suites(suites, owner, cases)
    elif schema:
        cases = creator_schema.cases()
        creator_schema.reject_invalid_suites(suites, owner, cases)
    else:
        cases = [{"id": f"invoice-{i}", "prompt": f"review-queue-ticket-{i} needs a status",
                  "followups": ["Now return the decision."],
                  "answer": ORACLE + str(i), "priority": i + 1, "must_pass": True,
                  "correction": "Use the uppercase review code and preserve the ticket number."} for i in range(4)]
    publication = {"operation_id": operation(), "expected_version": 0, "cases": cases}
    ref = call(suites, token=owner, data=publication)
    check(ref["version"] == 1 and ref["diagnostic_only"] is False and
          call(suites, token=owner, data=publication) == ref,
          "suite publication was not idempotent")
    check(status(suites, token=owner, data={**publication, "operation_id": operation()}) == 409,
          "stale publication succeeded")
    check(status(suites + "/1", token=other) in (403, 404), "non-creator saw authored cases")
    check(status(public + "/agents/" + agent + "/eval-suites/1", headers=business) in (401, 403, 404),
          "runtime key reached creator controls")
    gap = events and getattr(model, "unrelated_failure", False)
    if not gap and not order_gap and not order_repair:
        baseline_job = check_job(env, ref, cases)
    if events or schema:
        model.trials.clear()
    if orders:
        orders.check_offline()
    evolution = studio + "/evolution"
    policy = {"enabled": True, "mode": "SUGGEST_ONLY", "allowed_targets": ["PROMPT"],
              "max_generations": 2, "candidate_count": 2, "signal_threshold": 32,
              "canary_traffic_pct": 50, "min_canary_runs": 40, "max_canary_days": 1,
              "max_friction_rate_delta": 0, "max_prompt_growth_pct": 25, "min_targeted_gain": 0.1,
              "max_token_growth_pct": 100, "max_latency_growth_pct": 1000}
    if events:
        # Both conversational arms meet this minimum before the first event.
        # Only reviewed briefings can establish readiness on this suite.
        policy["min_canary_runs"] = 1
    def set_policy():
        req = urllib.request.Request(evolution + "/policy", method="PUT", data=json.dumps(policy).encode(),
                                     headers={"Authorization": "Bearer " + owner, "Content-Type": "application/json"})
        with HTTP.open(req, timeout=10) as res:
            check(json.load(res)["enabled"], "policy refused")
    if order_repair:
        policy.update(signal_threshold=1, min_canary_runs=2)
        set_policy()
        if order_repair is creator_outcomes:
            creator_outcomes.verify(env, model, orders, business, evolution, ref, cases, run_job, duplicate)
            return
        creator_feedback.verify_order_repair(order_repair, env, model, orders, business, evolution, ref, cases,
                                             run_job, compare_jobs)
        return
    if order_gap:
        reasons, missing = creator_feedback.ORDER_GAPS[order_gap]
        policy["signal_threshold"] = len(reasons)
        set_policy()
        job = run_job(env, ref, 1)
        creator_feedback.check_order_gap(env, model, orders, business, evolution, ref, cases, job, reasons, missing)
        return
    if gap:
        policy["signal_threshold"] = 1
        set_policy()
        creator_briefings.check_unreproduced(env, model, business, evolution)
        return
    set_policy()
    pin = {"suite_version": ref["version"], "suite_sha256": ref["sha256"]}
    trigger = evolution + "/trigger"
    check(status(trigger, data={**pin, "suite_version": 2}, token=owner,
                 headers={"Idempotency-Key": operation()}) == 409, "stale trigger started a campaign")
    op = {"Idempotency-Key": operation()}
    row = call(trigger, data=pin, token=owner, headers=op)
    cid = row["campaign_id"]
    check(call(trigger, data=pin, token=owner, headers=op)["campaign_id"] == cid, "duplicate campaign")

    def campaign(want, min_projected=0):
        def check_status():
            rows = call(evolution + "/campaigns", token=owner)
            if turns:
                creator_turns.check_private(rows)
                creator_turns.check_private(model.architect)
            current = next(row for row in rows if row["campaign_id"] == cid)
            check(current["rollout_status"] not in ("FAILED", "REJECTED"), "campaign failed " + str(current))
            check(current["rollout_status"] not in ("PROMOTED", "ROLLED_BACK") or
                  current["rollout_status"] == want, "unexpected rollout decision " + current["rollout_status"])
            if current["rollout_status"] == want:
                if want == "CANARY_ACTIVE":
                    check_live_feedback(current["trial"])
                if min_projected:
                    trial = current.get("trial", {})
                    if not (trial.get("business_traffic") and trial["baseline_runs"] and trial["candidate_runs"]):
                        return None
                    if trial["candidate_runs"] + trial["baseline_runs"] < min_projected:
                        return None
                return current
        return until(check_status, want, seconds=100)

    proposal = campaign("PENDING_APPROVAL")
    if events:
        creator_event_cases.check_arena(model, cases, proposal)
        model.trials.clear()
    if schema:
        creator_schema.check_arena(model, cases, proposal)
    if orders:
        orders.check_arena(model, cases, proposal)
    check(proposal["business_feedback_count"] == 0 and proposal["agent_suite"]["diagnostic_only"] is False,
          "manual campaign has incorrect evidence provenance")
    winner = proposal["winning_version"]
    score = next(c["scorecard"] for c in proposal["candidates"] if c.get("candidate_version") == winner)
    check(proposal["agent_suite"]["sha256"] == ref["sha256"] and
          (score["targeted_baseline"], score["targeted_eval_score"], score["anchor_eval_score"],
           score["security_block_rate"]) == (0, 1, 1, 1), "unverified candidate offered")
    check(len(model.architect) == 2, "wrong generation count " + str(len(model.architect)))
    private = {key, "private customer message"}
    creator_feedback.check_aggregate(proposal, model.architect, private)
    exposed = [c for c in cases if c["prompt"] in "".join(model.architect)]
    check(len(exposed) == 3 and (events or cases[0]["correction"] in model.architect[0]),
          "hidden cases reached synthesis or training input was omitted")
    for text in model.architect + [t for t, _ in model.prompts]:
        index = text.find(ORACLE)
        check(index == -1, "fixture target answer seen in " + text[max(0, index - 100):index + 110])
    decision = evolution + "/" + cid
    check(status(decision + "/approve", data={}, token=other) in (403, 404), "foreign approval")
    call(decision + "/approve", data={}, token=owner)
    campaign("CANARY_ACTIVE")
    check(status(decision + "/start-trial", data={}, token=owner) in (403, 409),
          "personal evidence was accepted in a business trial")
    def turn(identifier, message_id="from-im-1"):
        headers = {**business, "X-Lamp-User-ID": f"reader-{identifier}"}
        question = f"Confirm fulfillment-order-live-{identifier}" if orders else "review-queue-ticket-online"
        if events:
            question = creator_event_cases.QUESTION
        elif schema:
            question = creator_schema.LIVE
        data = {"external_session_key": f"account-{identifier}", "external_message_id": message_id,
                "text": question + " private customer message", "upsert_session": True}
        endpoint = public + "/agents/" + agent + "/messages"
        ack = call(endpoint, data=data, headers=headers)
        private.update((headers["X-Lamp-User-ID"], data["external_session_key"], message_id,
                        question, ack["run_id"], ack["session_id"]))
        duplicate = call(endpoint, data=data, headers=headers)
        check(all(ack[k] == duplicate[k] for k in ("run_id", "session_id", "event_id")), "IM replay diverged")
        run = public + "/runs/" + ack["run_id"]
        room = public + "/sessions/" + ack["session_id"]

        def completed():
            state = call(run, headers=headers)["status"]
            check(state not in ("FAILED", "CANCELED"), "business turn failed")
            return state == "COMPLETED"
        until(completed, "app key turn completion")
        version = call(room, headers=headers)["agent_version"]
        messages = call(room + "/events", headers=headers)
        check(all("run_id" not in row for row in messages),
              "personal feedback link crossed into business history")
        replies = [row.get("text") for row in messages if row.get("role") == "assistant"]
        if orders:
            orders.check_delivery(env, ack, version, identifier)
        expected = creator_tools.ANSWER if orders else ("pending" if version == 1 else ORACLE + "ONLINE")
        if events:
            expected = "pending" if version == 1 else creator_event_cases.REPLY
        if schema:
            check(replies, "missing customer handoff")
            creator_schema.check_delivery(replies[-1], version, winner)
        else:
            check(replies and replies[-1] == expected,
                  "customer received the wrong behavior for the assigned revision")
        check(status(run, headers={**headers, "X-Lamp-User-ID": "different-user"}) in (403, 404),
              "wrong end user read a business run")
        return version, run, room, headers

    runs = {}
    observed = {1: 0, winner: 0}
    for i in range(36):
        version, run, room, headers = turn(i)
        check(version in (1, winner), "unexpected cohort revision")
        observed[version] += 1
        runs[version] = (run, room, headers, i)
        if len(runs) == 2:
            break
    check(len(runs) == 2, "missing cohort")
    active = campaign("CANARY_ACTIVE", min_projected=i + 1)
    check(active["trial"]["candidate_runs"] + active["trial"]["baseline_runs"] == i + 1,
          "traffic counted twice or omitted")
    check(active["trial"]["baseline_runs"] == observed[1] and active["trial"]["candidate_runs"] == observed[winner]
          and not any(sum(arm.values()) for arm in active["trial"]["feedback"].values()),
          "unrated traffic entered the wrong arm or contributed feedback")
    run, room, headers, identifier = runs[winner]
    # Feedback for this failed candidate must never train the next baseline.
    if events:
        inventory = creator_briefings.Inventory(env, model, private)
        inventory.reject(campaign, i + 1, runs[1], runs[winner])
    elif compare_categories:
        per_side = category_regression(turn, campaign, runs, observed, winner, policy["min_canary_runs"])
    else:
        creator_feedback.vote(run, headers, "incorrect_answer" if schema else "slow_response")
    manual = campaign("ROLLED_BACK")
    creator_feedback.check_aggregate(manual, model.architect, private)
    check(call(room, headers=headers)["agent_version"] == 1, "rollback did not fence the old app session")
    version, _, restored_room, _ = turn(identifier, "after-rollback")
    check(version == 1 and restored_room == room, "existing customer did not return to baseline behavior")
    check("private customer message" not in json.dumps(call(evolution + "/campaigns", token=owner)),
          "customer text reached creator report")
    if compare_categories:
        check("wrong_tool" in manual.get("reason", "") and "trial" not in manual,
              "category rollback did not name the regression or retained a live trial")
        print(f"Canary · 2/{per_side} negative ratings on each arm · new wrong_tool rolled back", flush=True)
        return
    signal = "reviewed false positive" if events else "negative feedback"
    print(f"{agent} v1 · suite v1 · {len(cases)} failed cases · 2 generations · winner v{winner} · "
          f"{i+1} app turns · {signal} rolled back", flush=True)

    # Exercise the opposite decision too. One real, deduplicated negative vote
    # on the *current* version schedules the next campaign, without a trigger
    # request or any SQL injection of evaluation outcomes.
    policy.update(signal_threshold=1, min_canary_runs=2, max_generations=2 if orders else 1)
    set_policy()
    version, baseline, _, audience = turn("next-baseline")
    check(version == 1, "automatic campaign vote did not target the current release")
    reason = None if turns else ("wrong_tool" if orders else "incorrect_answer")
    if schema:
        reason = "incomplete_task"
    if events:
        reason = "false_negative"
        inventory.review_inbox(app["app_id"], audience)
    else:
        creator_feedback.vote(baseline, audience, reason)
    def scheduled():
        rows = call(evolution + "/campaigns", token=owner)
        check(len(rows) <= 2, "duplicate automatic campaigns")
        return next((r for r in rows if r["campaign_id"] != cid), None)
    cid = until(scheduled, "automatic campaign admission", seconds=40)["campaign_id"]
    replacement = campaign("PENDING_APPROVAL")
    if events:
        creator_event_cases.check_arena(model, cases, replacement)
    if schema:
        creator_schema.check_arena(model, cases, replacement, automatic=True)
    if orders:
        orders.check_arena(model, cases, replacement, automatic=True)
    check(replacement["business_feedback_count"] == 1, "duplicate votes changed the evidence count")
    creator_feedback.check_aggregate(replacement, model.architect[2:], private, automatic=True, reason=reason)
    promoted = replacement["winning_version"]
    check(promoted != winner and replacement["agent_suite"]["sha256"] == ref["sha256"],
          "revoked version reused or suite unpinned")
    check("private customer message" not in json.dumps(model.architect), "customer data entered synthesis")
    call(evolution + "/" + cid + "/approve", data={}, token=owner)
    cohorts = {1: [], promoted: []}
    for i in range(48):
        identifier = "new-" + str(i)
        version, run, room, headers = turn(identifier)
        cohorts[version].append((run, room, headers, identifier))
        if all(len(arm) >= 2 for arm in cohorts.values()):
            break
    check(all(len(arm) >= 2 for arm in cohorts.values()), "insufficient customer trial traffic")
    if events:
        if getattr(model, "wrong_live_copy", False):
            inventory.reject_wrong_copy(campaign, i + 1, cohorts[1], cohorts[promoted])
            check(turn("after-content-rollback")[0] == 1, "a new room received the wrong copy candidate")
            return
        inventory.promote(campaign, i + 1, cohorts[1], cohorts[promoted])
    campaign("PROMOTED")
    if events:
        print("Inventory traffic · false alarm rolled back · stale review closed · silent inbox review opened RSI · "
              "8 reviewed decisions across 4 customers · missing content held promotion until reviewed", flush=True)
    version, _, promoted_room, promoted_headers = turn("after-promotion")
    check(version == promoted, "a new room missed the promoted release")
    promoted_job = check_job(env, ref, cases, promoted)
    if orders:
        orders.check_offline()
        creator_events.verify(env, model, orders, promoted_room, promoted_headers)
    raw = compare_jobs(env, baseline_job, promoted_job)
    report = json.loads(raw)
    if schema:
        creator_schema.check_comparison(report)
    if turns:
        creator_turns.check_private(model.architect)
        creator_turns.check_comparison(report)
    if orders:
        check(report["continuation_mode"] == {"matched_pairs": len(cases), "unreported_pairs": 0},
              "comparison lost the tool execution policy")
        for group, count in (("baseline", 0), ("candidate", len(cases))):
            check(report[group]["replayed_batches"] == 0 and report[group]["tool_calls_expected"] == len(cases) and
                  report[group]["tool_calls_observed"] == report[group]["tool_calls_matched"] == count,
                  "SDK revision comparison disagrees with per-case tool evidence")
        print(f"Order lookup · identical text · 0 → {len(cases)} verified calls · 0 offline requests · "
              f"{orders.live} signed live calls", flush=True)
    steps = sum(1 + len(c.get("followups", [])) for c in cases)
    check(report["fixed"] == len(cases) and report["regressed"] == report["unchanged"] == 0 and
          report["baseline"]["passed"] == 0 and report["candidate"]["passed"] == len(cases) and
          report["baseline"]["total_steps"] == steps and
          report["candidate"]["total_steps"] == steps + (len(cases) if orders else 0),
          "post-promotion evaluation disagrees with actual restored customer behavior")
    if events:
        check(b"bin-" not in raw and creator_event_cases.SILENT_REASON.encode() not in raw,
              "event comparison exposed a payload or private suppression reason")
        creator_event_cases.check_comparison(report)
    campaigns = call(evolution + "/campaigns", token=owner)
    check(len(campaigns) == 2, "feedback replay scheduled a third campaign")
    for row in campaigns:
        if row["campaign_id"] == cid:
            creator_feedback.check_aggregate(row, model.architect[2:], private, automatic=True, reason=reason)
        else:
            creator_feedback.check_aggregate(row, model.architect[:2], private)
    print(f"One baseline vote ({reason or 'legacy'}) · automatic campaign · both cohorts observed · v{promoted} promoted · "
          f"{report['fixed']} fixed, {report['regressed']} regressed on identical suite", flush=True)


if __name__ == "__main__":
    version = {"system_prompt": BASE, "harness_defaults": {"max_steps": 12},
               "tool_policy": {"allowed_tools": []}, "sandbox_policy": "NONE"}
    with listen(PlatformModel, architect=[], prompts=[]) as model, evolution_stack(
            model, agent_id="subscription-review", agent_version=version, lumi_id="lumi") as env:
        scenario(env, model)
        companion(env)
    with creator_tools.tool_stack() as (env, model, orders):
        scenario(env, model, orders)
    # A baseline rating can open a later campaign. Keep it independent of
    # the existing single-vote admission and promotion tests.
    with creator_tools.tool_stack() as (env, model, orders):
        scenario(env, model, orders, compare_categories=True)
    for repair in (creator_restraint, creator_stages):
        with creator_tools.tool_stack(repair.OrderFixture) as (env, model, orders):
            scenario(env, model, orders, order_repair=repair)
    for duplicate in (False, True):
        with creator_tools.tool_stack(creator_outcomes.OrderFixture) as (env, model, orders):
            scenario(env, model, orders, order_repair=creator_outcomes, duplicate=duplicate)
    # Each automatic campaign consumes its feedback and starts a 24-hour cooldown.
    for gap in creator_feedback.ORDER_GAPS:
        with creator_tools.tool_stack() as (env, model, orders):
            scenario(env, model, orders, order_gap=gap)
    def effort(role, cfg, _env):
        if role in ("runtime", "evolved"):
            cfg["providers"]["endpoints"]["chat"]["reasoning_effort"] = "low"

    with listen(PlatformModel, architect=[], prompts=[]) as model, evolution_stack(
            model, agent_id="review-milestones", agent_version=version, configure=effort) as env:
        scenario(env, model, turns=True)
    stock = {**version, "system_prompt": creator_event_cases.BASE}
    # Separate apps and databases preserve the 24-hour admission cooldown.
    for unrelated, wrong_copy in ((False, False), (False, True), (True, False)):
        with listen(creator_event_cases.EventModel, architect=[], prompts=[], trials=[],
                    dispatches=[], unrelated_failure=unrelated, wrong_live_copy=wrong_copy) as model:
            with evolution_stack(model, agent_id=creator_event_cases.AGENT, agent_version=stock) as env:
                scenario(env, model, events=True)
    import creator_content
    creator_content.run(run_job)
    support = {**version, "system_prompt": creator_schema.BASE}
    with listen(creator_schema.SupportModel, architect=[], prompts=[], trials=[]) as model:
        with evolution_stack(model, agent_id=creator_schema.AGENT, agent_version=support) as env:
            scenario(env, model)
