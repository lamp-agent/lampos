"""Real customer event subscriptions and reviews, isolated from creator cases."""

import json
import os
import secrets
import sys
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from creator_event_cases import QUESTION, SILENT_REASON, SUBSCRIPTION
from creator_events import LamposBusinessClient, check_receipt, wait_for_batch
from phase4_recovery import ROOT, base, call, check, listen, status, until

sys.path.insert(0, str(ROOT / "examples" / "business-server"))
from server import Handler as InboxHandler, Inbox


def counts(*, pending=0, tp=0, tn=0, fp=0, fn=0, good=0, bad=0):
    return {"pending": pending, "failed": 0, "true_positives": tp, "true_negatives": tn,
            "false_positives": fp, "false_negatives": fn,
            **({"content_correct": good} if good else {}), **({"content_incorrect": bad} if bad else {})}


def check_unreproduced(env, model, headers, evolution):
    public = env.gateway + "/v1/agent-api"
    receipt = call(public + "/agents/" + env.agent_id + "/messages", headers=headers, data={
        "external_session_key": "private-inventory", "external_message_id": "from-im-1",
        "text": QUESTION, "upsert_session": True,
    })
    run = public + "/runs/" + receipt["run_id"]
    room = public + "/sessions/" + receipt["session_id"]
    until(lambda: call(run, headers=headers)["status"] == "COMPLETED", "inventory room")
    inventory = Inventory(env, model, set())
    inventory.review((run, room, headers, "private-inventory"), 0, "publish", "suppress")

    def diagnosis():
        rows = call(evolution + "/campaigns", token=env.token)
        check(len(rows) <= 1, "one review started multiple diagnoses")
        if not rows or rows[0]["rollout_status"] in ("QUEUED", "RUNNING"):
            return None
        return rows[0]

    result = until(diagnosis, "unreproduced missed-alert diagnosis", seconds=60)
    check(result["rollout_status"] == "REJECTED" and result["baseline_version"] == 1
          and result["reason"] == "briefing_feedback_not_reproduced"
          and result["business_feedback_reasons"] == {"false_negative": 1}
          and "missed alerts" in result["diagnosis_summary"] and not result.get("candidates")
          and not model.architect and model.trials and "depot-" not in json.dumps(result),
          "unrelated errors produced a candidate, disclosed customer data or lacked a diagnosis")
    print("Inventory feedback · only false positives offline · live miss not reproduced · no synthesis", flush=True)


@dataclass(frozen=True)
class Batch:
    app: LamposBusinessClient
    trigger: str
    revision: int
    external: str
    run: str
    terminal: str
    history: list
    item: str

    def check_state(self, state):
        receipt = {"status": self.terminal, "run_id": self.run, "batch_size": 1}
        check_receipt(self.app, self.trigger, self.external, receipt, state)

    def cancel(self):
        self.app.cancel_event_trigger(self.trigger, revision=self.revision)


class Inventory:
    def __init__(self, env, model, private):
        self.env = env
        self.model = model
        self.private = private
        self.private.update((SUBSCRIPTION, SILENT_REASON))

    def progress(self, campaign, chats, baseline, candidate):
        # The projection is asynchronous. Always poll the authenticated report,
        # including the period after a decision but before its human review.
        def projected():
            active = campaign("CANARY_ACTIVE", min_projected=chats)
            trial = active["trial"]
            check(trial["baseline_runs"] + trial["candidate_runs"] == chats,
                  "briefing counted as a customer conversation")
            report = json.dumps(active)
            check(not any(v in report for v in self.private), "customer data in active trial")
            return trial.get("briefings") == {"requires_publish": True, "requires_suppress": True,
                                              "baseline": baseline, "candidate": candidate}

        until(projected, "business briefing review counts", seconds=30)

    def observe(self, participant, available, observed, *, incorrect=False):
        _, room, headers, _ = participant
        sid = room.rsplit("/", 1)[1]
        app = LamposBusinessClient(self.env.gateway, app_key=headers["X-Lamp-App-Key"],
                                   user_id=headers["X-Lamp-User-ID"])
        original = app.get_session_events(sid)
        consumed = {r["id"] for r in call(room + "/runs", headers=headers)}
        trigger = app.create_event_trigger(self.env.agent_id, session_id=sid, instruction=SUBSCRIPTION,
                                           operation_id=str(uuid.uuid4()), coalesce_window_ms=1000, max_batch_size=1)
        tid, revision = trigger["id"], trigger["revision"]
        item, eid = "depot-" + uuid.uuid4().hex, str(uuid.uuid4())
        payload = {"item": item, "available": available, "reorder_point": 5}
        self.private.update((tid, item, eid))

        def push():
            return app.push_event(tid, payload, external_event_id=eid, trigger_revision=revision)

        check(not push()["duplicate"] and push()["duplicate"], "stock event receipt was not stable")
        terminal = "COMPLETED" if observed == "publish" else "COMPLETED_SUPPRESSED"
        rid = wait_for_batch(app, tid, [eid], room, headers, consumed, terminal, review_state="OPEN")
        self.private.add(rid)
        check(self.model.dispatches == [(eid, payload)], "event duplicated or missed by the live model")
        self.model.dispatches.clear()
        history = app.get_session_events(sid)
        if observed == "publish":
            expected_copy = "Restock unrelated-SKU." if incorrect else "Restock " + item + "."
            check(history[:-1] == original and history[-1].get("proactive") is True and
                  history[-1].get("text") == expected_copy and "run_id" not in history[-1],
                  "wrong inventory brief or disclosed internal receipt")
        else:
            check(history == original, "silent event changed the customer room")
        return Batch(app, tid, revision, eid, rid, terminal, history, item)

    @patch.dict(os.environ, {"NO_PROXY": "127.0.0.1", "no_proxy": "127.0.0.1"})
    def review(self, participant, available, expected, observed, *, pending=None, submit=None, content=None):
        question, room, headers, _ = participant
        sid = room.rsplit("/", 1)[1]
        batch = self.observe(participant, available, observed, incorrect=content == "incorrect")
        rid = batch.run
        run = self.env.gateway + "/v1/agent-api/runs/" + rid
        url = run + "/briefing-review"
        body = {"expected_decision": expected}
        kwargs = {}
        if content is not None:
            check(expected == observed == "publish", "content without a correct decision")
            body["content_verdict"] = content
            kwargs["content_verdict"] = content
        other = {**headers, "X-Lamp-Actor-ID": "other-reader", "X-Lamp-Actor-Type": "HUMAN"}
        check(status(url, headers=other, data=body) in (403, 404), "a different actor reviewed the brief")
        bot = {**headers, "X-Lamp-Actor-ID": headers["X-Lamp-User-ID"], "X-Lamp-Actor-Type": "AGENT"}
        check(status(url, headers=bot, data=body) in (403, 404), "an automated actor impersonated the subscriber")
        check(status(url, headers=headers, data={**body, "reason": batch.item}) == 400,
              "review accepted raw customer data")
        check(status(run + "/feedback", headers=headers, data={"rating": "negative"}) == 403,
              "ordinary feedback accepted on a scheduled run")
        check(status(question + "/briefing-review", headers=headers, data=body) in (403, 404, 409),
              "a conversation was reviewed as an event")
        if pending:
            pending()
        batch.check_state("OPEN")
        if submit:
            submit(batch)
            batch.check_state("REVIEWED")
        # Two independent deliveries of the same review must not double
        # the vote, even when it starts a campaign or triggers rollback.
        with ThreadPoolExecutor(max_workers=2) as pool:
            sdk_write = pool.submit(batch.app.review_briefing, rid, expected_decision=expected, **kwargs)
            check(status(url, headers=headers, data=body) == 204, "concurrent review receipt rejected")
            sdk_write.result(timeout=15)
        check(status(url, headers=headers, data=body) == 204, "subscriber could not retry a decision")
        if content:
            change = "incorrect" if content == "correct" else "correct"
            check(status(url, headers=headers, data={**body, "content_verdict": change}) == 409,
                  "conflicting content changed an existing vote")
            check(status(url, headers=headers, data={"expected_decision": expected}) == 204,
                  "decision retry cleared a content verdict")
        opposite = "suppress" if expected == "publish" else "publish"
        check(status(url, headers=headers, data={"expected_decision": opposite}) == 409,
              "subscriber changed a committed decision")
        check(status(url, headers=headers, data=body) == 204, "conflict changed the original review")
        check(status(url, headers=other, data=body) in (403, 404), "review retry leaked across actors")
        batch.check_state("REVIEWED")
        check(batch.app.get_session_events(sid) == batch.history, "review changed customer history")
        batch.cancel()
        batch.check_state("REVIEWED")
        return batch

    @patch.dict(os.environ, {"NO_PROXY": "127.0.0.1", "no_proxy": "127.0.0.1"})
    def reject(self, campaign, chats, baseline, candidate):
        self.progress(campaign, chats, counts(), counts())
        self.review(baseline, 5, "suppress", "suppress")
        self.progress(campaign, chats, counts(tn=1), counts())
        # A pending baseline observation cannot hide an adverse candidate
        # review. Once rolled back, that old observation must stay closed.
        outstanding = self.observe(baseline, 2, "publish")
        self.review(candidate, 5, "suppress", "publish",
                    pending=lambda: self.progress(campaign, chats, counts(tn=1, pending=1), counts(pending=1)))
        campaign("ROLLED_BACK")
        outstanding.check_state("CLOSED")
        url = self.env.gateway + "/v1/agent-api/runs/" + outstanding.run + "/briefing-review"
        check(status(url, headers=baseline[2], data={"expected_decision": "publish"}) == 409,
              "closed review accepted after rollback")
        outstanding.cancel()
        outstanding.check_state("CLOSED")

    @patch.dict(os.environ, {"NO_PROXY": "127.0.0.1", "no_proxy": "127.0.0.1"})
    def review_inbox(self, app_id, headers, *, wrong_copy=None, expected_reply="pending"):
        # Only the business backend knows the platform session and run IDs.
        # A customer reviews by local batch ID. A verdict on a delivered
        # notice also requires its exact business message ID.
        published = wrong_copy is not None
        observed = "publish" if published else "suppress"
        owner, token = headers["X-Lamp-User-ID"], secrets.token_hex(32)
        key, slug = headers["X-Lamp-App-Key"], "inventory"
        external = f"desk:{owner}:{slug}"
        reference = "change-" + uuid.uuid4().hex
        public = self.env.gateway + "/v1/agent-api"
        app = LamposBusinessClient(self.env.gateway, app_key=key, user_id=owner)
        with TemporaryDirectory() as tmp:
            inbox = Inbox(Path(tmp) / "desk.db", self.env.gateway, app_id, self.env.agent_id, key, {owner: token})
            with listen(InboxHandler, inbox=inbox) as server:
                room = base(server.server_port) + "/rooms/" + slug
                im, reviews = room + "/messages", room + "/briefing-reviews"
                sent = call(im, token=token, data={"request_id": "initial", "text": QUESTION})
                check(set(sent) == {"message_id"}, "customer received a platform receipt")
                receipt = app.send_agent_message(self.env.agent_id, QUESTION, external_session_key=external,
                                                 external_message_id=sent["message_id"])
                check(receipt["duplicate"], "backend recovery created a second customer turn")
                run = public + "/runs/" + receipt["run_id"]
                session = public + "/sessions/" + receipt["session_id"]
                self.private.update((reference, token, sent["message_id"], external, receipt["run_id"],
                                     receipt["session_id"]))
                until(lambda: call(run, headers=headers)["status"] == "COMPLETED", "inbox question")
                original = call(im, token=token)
                first, reply = original["messages"]
                check(first["id"] == reply["reply_to"] == sent["message_id"] and reply["text"] == expected_reply,
                      "customer room did not receive the baseline answer")

                def submit(batch):
                    inbox.register_event(owner, slug, batch.trigger, batch.external, reference=reference)
                    page = call(reviews, token=token)
                    item, = page["batches"]
                    review_id = item["id"]
                    review_url = reviews + "/" + review_id
                    self.private.add(review_id)
                    check(len(review_id) == 32 and review_id not in (batch.run, batch.trigger, batch.external,
                                                                    first["id"], reply["id"])
                          and item == {"id": review_id, "references": [reference], "actual_decision": observed,
                                       "review_state": "OPEN"} and not page["more"],
                          "batch lacked a local review or disclosed internal metadata")
                    current = call(im, token=token)
                    vote = {"expected_decision": "publish"}
                    if published:
                        notice = current["messages"][-1]
                        check(current["messages"][:-1] == original["messages"] and notice["kind"] == "briefing"
                              and notice["text"] == wrong_copy, "wrong notification in customer IM")
                        self.private.add(notice["id"])
                        check(call(review_url, token=token) == {"message_id": notice["id"], "text": wrong_copy},
                              "batch did not resolve to the published business message")
                        vote.update(content_verdict="incorrect", message_id=notice["id"])
                        check(status(review_url, token=token, data={**vote, "message_id": reply["id"]}) == 404,
                              "a different message was accepted as the briefing")
                        batch.check_state("OPEN")
                    else:
                        check(current == original, "silent batch appeared in business IM")
                    for _ in range(2):
                        check(status(review_url, token=token, data=vote) == 204, "customer review rejected")
                    item["review_state"] = "REVIEWED"
                    check(call(reviews, token=token) == page and call(im, token=token) == current,
                          "review changed local IDs or IM history")

                self.review((run, session, headers, slug), 0, "publish", observed, submit=submit,
                            content="incorrect" if published else None)
                check(call(im, token=token)["cursor"] == original["cursor"] + int(published),
                      "idempotent reviews added messages")

    def promote(self, campaign, chats, baseline, candidate):
        # Two distinct customers per arm. A healthy conversational cohort and
        # enough positive reviews cannot substitute for a missing quiet review.
        self.progress(campaign, chats, counts(), counts())
        self.review(baseline[0], 0, "publish", "suppress")
        self.review(candidate[0], 0, "publish", "publish", content="correct")
        self.review(baseline[1], 2, "publish", "publish", content="correct")
        missing = self.review(candidate[1], 2, "publish", "publish")
        self.progress(campaign, chats, counts(tp=1, fn=1, good=1), counts(tp=2, good=1))
        self.review(baseline[0], 5, "suppress", "suppress")
        self.review(candidate[0], 5, "suppress", "suppress")
        self.review(baseline[1], 8, "suppress", "suppress")
        self.review(candidate[1], 8, "suppress", "suppress",
                    pending=lambda: self.progress(campaign, chats, counts(tp=1, fn=1, tn=2, good=1),
                                                  counts(tp=2, tn=1, good=1, pending=1)))
        # All 8 decisions are now complete. No unknown body may pass the gate.
        self.progress(campaign, chats, counts(tp=1, fn=1, tn=2, good=1), counts(tp=2, good=1, tn=2))
        for _ in range(2):
            missing.app.review_briefing(missing.run, expected_decision="publish", content_verdict="correct")

    def reject_wrong_copy(self, campaign, chats, baseline, candidate):
        self.review(baseline[0], 0, "publish", "suppress")
        # Until the baseline publication is reviewed, the two arms cannot
        # be compared. Both bad copies must count as true positives.
        self.review(candidate[0], 0, "publish", "publish", content="incorrect")
        self.review(candidate[1], 2, "publish", "publish", content="incorrect")
        self.progress(campaign, chats, counts(fn=1), counts(tp=2, bad=2))
        self.review(baseline[1], 2, "publish", "publish", content="correct")
        result = campaign("ROLLED_BACK")
        check("incorrect_briefing" in result.get("reason", "") and "trial" not in result and
              "unrelated-SKU" not in json.dumps(result), "content regression lacked an isolated rollback")
        print("Inventory · both publications correct decisions · 2 wrong item identifiers · rolled back", flush=True)
