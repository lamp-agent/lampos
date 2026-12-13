"""Optional Linux integration check on the repository's disposable test stack."""
import json
import secrets
import sys
import time
import uuid
from pathlib import Path
from tempfile import TemporaryDirectory

from server import Inbox
from lampos_sdk import LamposBusinessClient, LamposClient
from client import call
from test_server import running


INSTRUCTION = "Report only changes to shipping time at depot A6."
BRIEF = "Depot A6 dispatch moved to 16:30."
PRIVATE = "Confirm my request."


def check_briefing(inbox, url, token, business, agent, sent):
    # An independent backend job can recover the same session via its
    # original idempotent submission. The customer never supplies a session.
    receipt = business.send_agent_message(agent, PRIVATE, external_session_key="desk:alice:case-1",
                                          external_message_id=sent["message_id"])
    assert receipt["duplicate"]
    trigger = business.create_event_trigger(agent, session_id=receipt["session_id"], instruction=INSTRUCTION,
                                            operation_id=str(uuid.uuid4()), coalesce_window_ms=1000, max_batch_size=1)
    try:
        for retry in (False, True):
            ack = business.push_event(trigger["id"], {"dispatch": "16:30"}, external_event_id="dispatch-1",
                                      trigger_revision=trigger["revision"])
            assert ack["duplicate"] is retry
            inbox.register_event("alice", "case-1", trigger["id"], ack["external_event_id"], reference="change-1")
        deadline = time.monotonic() + 40
        while time.monotonic() < deadline:
            status, page = call(url, token, query="?after=2")
            assert status == 200, (status, page.get("error"))
            if page["messages"]:
                break
            time.sleep(.2)
        else:
            raise AssertionError("No proactive dispatch notice in the customer inbox")
        notice, = page["messages"]
        assert page["cursor"] == 3 and not page["more"]
        assert notice == dict(position=3, id=notice["id"], role="assistant", kind="briefing",
                              text=BRIEF, proactive=True, reply_to=None)
        assert call(url, token, {"rating": "negative"}, feedback_id=notice["id"])[0] == 404
        # This app intentionally did not opt into a business trial. A
        # delivered message alone does not confer permission to review.
        status, reviews = call(url, token, reviews=True)
        assert status == 200
        batch, = reviews["batches"]
        assert batch == dict(id=batch["id"], references=["change-1"], actual_decision="publish",
                             review_state="INELIGIBLE")
        assert call(url, token, {"expected_decision": "suppress"}, review_id=batch["id"])[0] == 409
        assert call(url, token, review_id=batch["id"])[0] == 409
        content = dict(expected_decision="publish", message_id=notice["id"], content_verdict="correct")
        assert call(url, token, content, review_id=batch["id"])[0] == 409
        return page, reviews
    finally:
        business.cancel_event_trigger(trigger["id"], revision=trigger["revision"])


def check(gateway, owner_token, agent):
    # A test-only creator provisions the managed app. The inbox receives
    # only its application key, exactly as it would in a separate process.
    creator = LamposClient(gateway, access_token=owner_token).creator
    grant = creator.create_app("Customer inbox check", agent)
    accounts = {"alice": secrets.token_hex(32), "bob": secrets.token_hex(32)}
    app = grant.app
    revoked = False
    try:
        with TemporaryDirectory() as tmp:
            def reopen():
                return Inbox(Path(tmp) / "im.db", gateway, app["app_id"], agent, grant.app_key, accounts)

            body = {"request_id": "one", "text": PRIVATE}
            with running(reopen()) as url:
                status, sent = call(url, accounts["alice"], body)
                assert status == 202, (status, sent.get("error"))
            # Drop the whole HTTP service before observing the answer.
            inbox = reopen()
            with running(inbox) as url:
                token = accounts["alice"]
                assert call(url, token, body) == (202, sent)
                assert call(url, token, dict(body, text="Changed"))[0] == 409
                assert call(url, accounts["bob"])[1]["messages"] == []
                assert call(url, accounts["bob"], body)[1]["message_id"] != sent["message_id"]
                deadline = time.monotonic() + 30
                while time.monotonic() < deadline:
                    status, page = call(url, token)
                    assert status == 200, (status, page.get("error"))
                    if len(page["messages"]) >= 2:
                        break
                    time.sleep(.2)
                assert [m["role"] for m in page["messages"]] == ["user", "assistant"]
                assert page["messages"][0]["id"] == page["messages"][1]["reply_to"] == sent["message_id"]
                assert call(url, token, query="?after=1")[1]["messages"] == page["messages"][1:]
                reply = page["messages"][1]["id"]
                vote = {"rating": "negative", "reason": "incorrect_answer"}
                assert call(url, token, vote, feedback_id=sent["message_id"])[0] == 404
                assert call(url, accounts["bob"], vote, feedback_id=reply)[0] == 404
                assert call(url, token, vote, feedback_id=reply) == (204, None)
                business = LamposBusinessClient(gateway, app_key=grant.app_key, user_id="alice")
                briefing, reviews = check_briefing(inbox, url, token, business, agent, sent)
                assert call(url, accounts["bob"], reviews=True)[1]["batches"] == []
                assert all(not item["proactive"] for item in call(url, accounts["bob"])[1]["messages"])
            with running(reopen()) as url:
                assert call(url, token, query="?after=2") == (200, briefing)
                assert call(url, token, reviews=True) == (200, reviews)
                assert call(url, token, vote, feedback_id=reply) == (204, None)
                assert call(url, token, {"rating": "negative"}, feedback_id=reply) == (204, None)
                assert call(url, token, dict(vote, reason="slow_response"), feedback_id=reply)[0] == 409
                creator.revoke_app(app["app_id"], revision=app["revision"])
                revoked = True
                assert call(url, token)[0] == 403
                assert call(url, token, reviews=True)[0] == 403
                assert call(url, token, vote, feedback_id=reply)[0] == 403
    finally:
        if not revoked:
            creator.revoke_app(app["app_id"], revision=app["revision"])
    print(agent, "· managed app · restart · retry · two accounts · reply · briefing · feedback · revoke passed")


if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "deploy" / "tests"))
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lumi"))
    from phase4_recovery import listen
    from phase19_evolution import ModelFixture
    from phase19_setup import evolution_stack
    from register import register

    class DeskModel(ModelFixture):
        def complete(self, req):
            messages = json.dumps(req["messages"])
            if INSTRUCTION not in messages:
                return super().complete(req)
            tools = [t["function"]["name"] for t in req.get("tools", [])]
            isolated = (PRIVATE not in messages and "16:30" in messages and "PROACTIVE_EVENT_BATCH" in messages
                        and tools == ["suppress_proactive_output"])
            self.respond(req, BRIEF if isolated else "Unexpected briefing context")

    with listen(DeskModel) as model, evolution_stack(model) as stack:
        check(stack.gateway, stack.token, stack.agent_id)
        register(LamposClient(stack.gateway, access_token=stack.token), "PRIVATE", None)
        check(stack.gateway, stack.token, "lumi")
