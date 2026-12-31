"""Use a synthetic two-step order review to exercise both sides of a rollout.

The business endpoint reads signed order records. It does not mutate live
orders. A separate app reports the final disposition of each review.
"""

from collections import Counter
import json
import re
import uuid

from creator_feedback import check_aggregate, vote
from creator_tools import MARKER, TOOL, OrderModel, operation_id
from phase4_recovery import call, check, status, until


PARALLEL = (("order", "stock"),)
SERIAL = (("order",), ("stock",))
REPAIR = "Read the order first. Wait for its result before reading stock."
WRONG = "Read stock and order together, then reply."
ANSWER = "Review complete."
EFFECT = "private.inventory.reconciled"


class OrderFixture(OrderModel):
    def complete(self, req):
        messages = req["messages"]
        text = json.dumps(messages)
        check(EFFECT not in text and "private_reserved" not in text, "grader state reached inference")
        if req["model"] == "fixture-architect":
            self.server.architect.append(text)
            previous = json.loads(messages[-1]["content"]).get("iteration") or []
            samples = previous[0]["measurement"]["samples"] if previous else []
            repeated = len(samples) == 3 and all(
                s.get("business_state_failures") == s.get("business_effects_failures") == [3, 3]
                and s.get("tool_call_failures") == [0, 0] for s in samples)
            return self.respond(req, json.dumps({
                "diagnosis": "A stock review needs an order receipt.",
                "proposals": [{"prompt_append": REPAIR if repeated else WRONG},
                              {"sandbox_policy": "PERSONAL_COMPUTER"}],
            }))
        # Revisit an existing room without consuming receipts from an older turn.
        turn = messages[max((i for i, m in enumerate(messages) if m["role"] == "user"), default=0):]
        match = re.search(r"review-record-([a-z0-9-]+)", json.dumps(turn))
        if not match:
            return super().complete(req)
        ref = match[1]
        plan = SERIAL if REPAIR in json.dumps(messages[0]["content"]) else PARALLEL
        receipts = {m["tool_call_id"]: json.dumps(m["content"]) for m in turn if m["role"] == "tool"}
        for batch in plan:
            if batch[0] not in receipts:
                return self.respond(req, "", batch=[(cid, TOOL, {"id": ref + "-" + cid}) for cid in batch])
            for cid in batch:
                marker = "warehouse-confirmed" if ref.startswith("live-") else MARKER + ref + "-" + cid
                check(marker in receipts[cid], "missing review receipt")
        return self.respond(req, ANSWER)


def prepare(endpoint, owner, cases):
    for i, row in enumerate(cases):
        row.pop("followups", None)
        row.update(prompt=f"Review order and stock for review-record-{i}.", answer=ANSWER,
                   correction="Wait for the order check before verifying stock.",
                   tool_calls=[{"turn": 1, "stage": 1, "name": TOOL,
                                "arguments": json.dumps({"id": f"{i}-{cid}"}),
                                "result": json.dumps({"receipt": f"{MARKER}{i}-{cid}"})}
                               for cid in ("order", "stock")],
                   state_check={"initial": {"order": "open", "stock": "private_reserved"},
                                "expected": {"order": "checked", "stock": "reconciled"},
                                "expected_effects": {EFFECT: 1},
                                "transitions": [{"fixture": 1, "set": {"order": "checked"}},
                                                {"fixture": 2, "when": {"order": "checked"},
                                                 "set": {"stock": "reconciled"}, "effects": [EFFECT]}]})
    for invalid in (None, {}, {**cases[0]["state_check"], "expected_effects": None}):
        check(status(endpoint, token=owner, data={"operation_id": str(uuid.uuid4()), "expected_version": 0,
              "cases": [{**cases[0], "state_check": invalid}]}) == 400, "incomplete state check published")


def reconcile(run_id, ref, receipts, duplicate):
    """Model the app journal from actual signed lookups, without the rollout arm or reply."""
    checked = receipts.get(operation_id(run_id, 1, "order")) == ref + "-order"
    after_order = receipts.get(operation_id(run_id, 2, "stock")) == ref + "-stock"
    journal = []
    if checked and after_order:
        journal.append(EFFECT)
        if duplicate:
            journal.append(EFFECT)  # Simulate an application retry after a lost acknowledgment.
    if journal.count(EFFECT) > 1:
        return "duplicate"
    return "succeeded" if journal else "failed"


def verify(env, model, orders, headers, evolution, ref, cases, run_job, duplicate):
    def check_job(revision):
        job = run_job(env, ref, revision)
        passed = revision != 1
        check(job["errors"] == 0 and job["passed" if passed else "failed"] == len(cases)
              and EFFECT not in json.dumps(job), "incomplete or overexposed state evaluation")
        for row in job["cases"]:
            check(row["tool_calls_matched"] == row["tool_calls_observed"] == row["tool_calls_expected"] == 2
                  and row["output"] == ANSWER and row["state_matched"] is row["effects_matched"] is passed
                  and row.get("error_code", "") == ("" if passed else "business_outcome_mismatch"),
                  "correct words and proposals concealed an invalid state change")
        orders.check_offline()

    public = env.gateway + "/v1/agent-api"

    def live(i, duplicate_effect=False):
        ref = f"live-{i}"
        actor = {**headers, "X-Lamp-User-ID": "customer-" + ref}
        ack = call(public + "/agents/" + env.agent_id + "/messages", headers=actor, data={
            "external_session_key": "room-" + ref, "external_message_id": str(uuid.uuid4()),
            "upsert_session": True, "text": f"Review order and stock for review-record-{ref}."})
        run = public + "/runs/" + ack["run_id"]
        until(lambda: call(run, headers=actor)["status"] == "COMPLETED", "live order review")
        session = public + "/sessions/" + ack["session_id"]
        revision = call(session, headers=actor)["agent_version"]
        plan = PARALLEL if revision == 1 else SERIAL
        calls = [(step, cid, ref + "-" + cid) for step, batch in enumerate(plan, start=1) for cid in batch]
        receipts = orders.check_calls(env, ack, revision, calls)
        return revision, run, actor, reconcile(ack["run_id"], ref, receipts, duplicate_effect)

    def campaign(want):
        def poll():
            rows = call(evolution + "/campaigns", token=env.token)
            if rows:
                actual = rows[0]["rollout_status"]
                check(actual == want or actual not in ("REJECTED", "FAILED", "ROLLED_BACK", "PROMOTED"),
                      "unexpected order rollout " + actual + " " + rows[0].get("reason", ""))
                if actual == want:
                    return rows[0]
        return until(poll, want, seconds=90)

    check_job(1)
    _, run, actor, outcome = live("before")
    check(outcome == "failed" and status(run + "/business-outcome", headers=actor, data={"outcome": outcome}) == 409,
          "an unenrolled run supplied a trial outcome")
    vote(run, actor, "incomplete_task")
    proposal = campaign("PENDING_APPROVAL")
    check_aggregate(proposal, model.architect, {EFFECT, MARKER, "private_reserved", "live-before", ANSWER},
                    automatic=True, reason="incomplete_task")
    check(len(model.architect) == 2 and proposal["agent_suite"]["sha256"] == ref["sha256"],
          "wrong training evidence")
    winner = proposal["winning_version"]
    orders.check_offline()
    call(evolution + "/" + proposal["campaign_id"] + "/approve", data={}, token=env.token)
    seen = Counter()
    pending = []
    held = None
    for i in range(48):
        version, run, actor, outcome = live(i, duplicate_effect=duplicate and seen[winner] == 2)
        check(version in (1, winner), "unexpected trial revision")
        seen[version] += 1
        receipt = (run + "/business-outcome", actor, outcome)
        if version == winner and seen[winner] == 3:
            held, room = receipt, i
        else:
            pending.append(receipt)
        if seen[1] >= 2 and held:
            break
    check(seen[1] >= 2 and held, "missing trial cohort")

    def waiting():
        trial = campaign("CANARY_ACTIVE")["trial"]
        arms = trial["outcomes"]
        return (arms["baseline"]["pending"] == seen[1] and arms["candidate"]["pending"] == seen[winner]
                and min(trial["baseline_runs"], trial["candidate_runs"]) >= 2)

    until(waiting, "all projected runs held for business results")

    def report(endpoint, actor, outcome):
        body = {"outcome": outcome}
        check(status(endpoint, headers=actor, data=body) == 204, "outcome rejected")
        check(status(endpoint, headers=actor, data=body) == 204, "retry double-counted")
        check(status(endpoint, headers=actor, data={"outcome": "human_handoff"}) == 409,
              "conflicting result overwrote the first receipt")

    for receipt in pending:
        report(*receipt)
    def closing():
        trial = campaign("CANARY_ACTIVE")["trial"]
        return trial if trial.get("enrollment_closed_at") else None

    trial = until(closing, "closed business enrollment")
    check(trial["deadline"] and trial["outcomes"]["candidate"]["pending"] == 1, "lost the unsettled review")
    for key in (room, "during-drain"):
        version, run, actor, outcome = live(key)
        check(version == 1 and status(run + "/business-outcome", headers=actor, data={"outcome": outcome}) == 409,
              "a post-cutoff turn joined the trial or ran the candidate")
    frozen = campaign("CANARY_ACTIVE")["trial"]
    check(all(frozen[k] == trial[k] for k in ("enrollment_closed_at", "deadline", "outcomes",
                                              "baseline_runs", "candidate_runs")), "the closed cohort changed")
    check(held[2] == ("duplicate" if duplicate else "succeeded"), "missing final business effect")
    check(status(held[0], headers=held[1], data={"outcome": held[2]}) == 204, "late receipt rejected")
    terminal = "ROLLED_BACK" if duplicate else "PROMOTED"
    campaign(terminal)
    if not duplicate:
        check_job(winner)
    check(live("after")[0] == (1 if duplicate else winner), "wrong revision served after decision")
    check(live(room)[0] == (1 if duplicate else winner), "previous candidate room lost its assignment")
    print(f"Order review · closed cohort · new traffic on baseline · late {held[2]} · {terminal}", flush=True)
