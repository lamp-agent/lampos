"""Public SDK event stream on an existing customer room after promotion."""

import json
import os
import sys
import uuid
from unittest.mock import patch

from phase4_recovery import ROOT, call, check, status, until

sys.path.insert(0, str(ROOT / "sdk" / "python"))
from lampos_sdk import LamposBusinessClient, LamposError


INSTRUCTION = "Report only changes to dispatch times for warehouse Q7."
BRIEF = "Warehouse Q7 moved dispatch to 16:30."
QUIET = "dispatch-unchanged"
CHANGED = "dispatch-rescheduled"
SUPPRESS = "suppress_proactive_output"


def respond(model, request):
    """Route by the trigger instruction, independently of the event and tool list."""
    messages = json.dumps(request["messages"])
    if request["model"] != "fixture-live" or INSTRUCTION not in messages:
        return False
    model.server.briefs.put(request)
    if QUIET in messages:
        model.respond(request, "", (SUPPRESS, {"reason": "internal-no-dispatch-change"}))
    else:
        model.respond(request, BRIEF)
    return True


def check_receipt(app, tid, external_id, receipt, review_state=None):
    # Requesting review metadata must never change an older client's receipt.
    current = app.get_event_status(tid, external_event_id=external_id, include_review=True)
    expected = {**receipt, "review_state": review_state} if review_state else receipt
    check(current == expected, "unexpected review state or additional event fields")
    check(app.get_event_status(tid, external_event_id=external_id) == receipt,
          "legacy event receipt changed after an opt-in status read")


def wait_for_batch(app, tid, event_ids, room, headers, consumed, terminal, *, review_state):
    # Resolve by receipt even for silence, when history has no new message.
    # A room scan alone cannot correlate concurrently fired subscriptions.
    def poll():
        row = app.get_event_status(tid, external_event_id=event_ids[0])
        if row["status"] == terminal:
            return row["run_id"]
        check(row["status"] not in ("FAILED", "CANCELED", "COMPLETED", "COMPLETED_SUPPRESSED",
                                    "QUARANTINED_POISON_PILL"), "unexpected business event outcome " + row["status"])
    run_id = until(poll, "business event " + terminal, seconds=40)
    receipt = {"status": terminal, "run_id": run_id, "batch_size": len(event_ids)}
    for external_id in event_ids:
        check_receipt(app, tid, external_id, receipt, review_state)
    batches = [(r["id"], r["status"]) for r in call(room + "/runs", headers=headers)
               if r["origin"] == "PROACTIVE_EVENT_BATCH" and r["id"] not in consumed]
    check(batches == [(run_id, terminal)], "event retry created extra work or receipt points at a different run")
    endpoint = room.rsplit("/sessions/", 1)[0] + "/triggers/" + tid + "/event-status"
    body = {"external_event_id": event_ids[0]}
    check(call(endpoint, headers=headers, data=body) == receipt, "raw receipt exposed extra event data")
    detail = {**body, "include_review": True}
    check(call(endpoint, headers=headers, data=detail) == {**receipt, "review_state": review_state},
          "raw review status disagrees with SDK or exposed private data")
    for identity in ({"X-Lamp-Actor-ID": "other-reader", "X-Lamp-Actor-Type": "HUMAN"},
                     {"X-Lamp-User-ID": "different-user"}):
        for query in (body, detail):
            check(status(endpoint, headers={**headers, **identity}, data=query) in (403, 404),
                  "another participant could resolve a private event receipt")
    consumed.add(run_id)
    return run_id


@patch.dict(os.environ, {"NO_PROXY": "127.0.0.1", "no_proxy": "127.0.0.1"})
def verify(env, model, orders, room, headers):
    sid = room.rsplit("/", 1)[1]
    app = LamposBusinessClient(env.gateway, app_key=headers["X-Lamp-App-Key"], user_id=headers["X-Lamp-User-ID"])
    session = app.get_session(sid)
    check(session["app_id"] == orders.app and session["agent_id"] == env.agent_id and session["topology"] == "DIRECT"
          and session["viewer"]["actor_id"] == headers["X-Lamp-User-ID"]
          and session["viewer"]["actor_type"] == "HUMAN", "expected the existing customer session")
    original = app.get_session_events(sid)
    check(not any(r.get("proactive") for r in original), "ordinary messages marked as proactive")
    check(any("private customer message" in r.get("text", "") for r in original),
          "missing private conversation marker before event test")

    spec = dict(session_id=sid, instruction=INSTRUCTION, operation_id=str(uuid.uuid4()),
                coalesce_window_ms=60000, max_batch_size=2)
    trigger = app.create_event_trigger(env.agent_id, **spec)
    tid, revision = trigger["id"], trigger["revision"]
    check(app.create_event_trigger(env.agent_id, **spec)["id"] == tid and
          [t["id"] for t in app.list_event_triggers(env.agent_id, session_id=sid)] == [tid],
          "event subscription retry created a second trigger")
    endpoint = env.gateway + "/v1/agent-api/triggers/" + tid
    check(status(endpoint, headers={**headers, "X-Lamp-Actor-ID": "other-reader",
                                    "X-Lamp-Actor-Type": "HUMAN"}) in (403, 404),
          "another participant could inspect the subscription")
    try:
        app.push_event(tid, {"change": CHANGED}, external_event_id="stale", trigger_revision=revision + 1)
    except LamposError as err:
        check(err.status == 412, "wrong event revision did not fail its precondition")
    else:
        raise AssertionError("accepted a stale event revision")

    consumed = set()
    for change, terminal in ((QUIET, "COMPLETED_SUPPRESSED"), (CHANGED, "COMPLETED")):
        event_ids = [str(uuid.uuid4()), str(uuid.uuid4())]
        event = {"change": change, "dispatch": {"site": "Q7", "time": "16:30" if change == CHANGED else "16:00"}}

        def push(event_id):
            return app.push_event(tid, event, external_event_id=event_id, trigger_revision=revision)

        check(not push(event_ids[0])["duplicate"] and push(event_ids[0])["duplicate"],
              "event receipt was not idempotent")
        check_receipt(app, tid, event_ids[0], {"status": "BUFFERED"})
        check(not push(event_ids[1])["duplicate"], "two distinct event IDs were collapsed")
        rid = wait_for_batch(app, tid, event_ids, room, headers, consumed, terminal, review_state="INELIGIBLE")
        review = env.gateway + "/v1/agent-api/runs/" + rid + "/briefing-review"
        check(status(review, headers=headers, data={"expected_decision": "publish"}) in (403, 404, 409),
              "a tool-only evaluation suite admitted a production event review")
        check(all(push(eid)["duplicate"] for eid in event_ids), "consumed event lost its receipt")
        check(model.briefs.qsize() == 1, "expected exactly one model request per batch")
        request = model.briefs.get_nowait()
        observed = json.dumps(request["messages"])
        check(change in observed and all(eid in observed for eid in event_ids)
              and event["dispatch"]["time"] in observed,
              "model missed the business event")
        check(all(marker not in observed for marker in ("private customer message", "fulfillment-order-live-",
                                                       "warehouse-confirmed", headers["X-Lamp-App-Key"])),
              "prior chat, credentials or tool result reached scheduled analysis")
        check([tool["function"]["name"] for tool in request.get("tools", [])] == [SUPPRESS],
              "managed event received ambient tool access")
        orders.check_offline()
        history = app.get_session_events(sid)
        if change == QUIET:
            check(history == original, "suppressed dispatch check changed the conversation")
        else:
            check(history[:-1] == original and history[-1]["role"] == "assistant"
                  and history[-1].get("proactive") is True and not history[-1].get("personal_pulse")
                  and history[-1]["text"] == BRIEF and "tool" not in history[-1]
                  and "run_id" not in history[-1], "the final brief was missing or contained internal data")
            check(app.get_session_events(sid, after_seq=original[-1]["seq_no"]) == [history[-1]],
                  "history cursor skipped or duplicated the business brief")

    last = str(uuid.uuid4())
    app.push_event(tid, {"change": QUIET}, external_event_id=last, trigger_revision=revision)
    check_receipt(app, tid, last, {"status": "BUFFERED"})
    app.cancel_event_trigger(tid, revision=revision)
    check_receipt(app, tid, last, {"status": "CANCELED"})
    check(len(consumed) == 2 and model.briefs.empty(), "unexpected duplicate dispatch check")
    print("Managed events · 4 receipts → 2 batches · 1 suppressed · 1 brief · 1 canceled before dispatch · "
          "0 external calls", flush=True)
