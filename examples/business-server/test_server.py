"""Exercise the customer-facing HTTP API and real SDK against a local Gateway fixture."""
import json
import os
import secrets
import sqlite3
import subprocess
import sys
import tempfile
import threading
import unittest
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

from client import call
from server import REVIEW_PAGE, SCHEMA, Inbox, Problem, serve


@contextmanager
def running(target):
    with (serve(target) if isinstance(target, Inbox) else target) as server:
        thread = threading.Thread(target=server.serve_forever, args=(.02,))
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
        finally:
            server.shutdown()
            thread.join()


class Gateway(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def reply(self, data, status=200):
        self.send_response(status)
        self.end_headers()
        self.wfile.write(json.dumps(data).encode())

    def dispatch(self):
        state = self.server
        user = self.headers.get("X-Lamp-User-ID")
        url = urlsplit(self.path)
        state.paths.append(url.path)
        if (self.headers.get("X-Lamp-App-Key") != state.key or self.headers.get("Authorization") or
                self.headers.get("X-Lamp-Actor-ID") != user or self.headers.get("X-Lamp-Actor-Type") != "HUMAN"):
            return self.reply({}, 403)
        if self.command == "POST" and url.path == "/v1/agent-api/agents/lumi/messages":
            data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            room, message = data["external_session_key"], data["external_message_id"]
            state.posts.append((room, message))
            duplicate = (room, message) in state.receipts
            if room not in state.rooms:
                sid = str(uuid.uuid4()) if state.uuid_rooms else "session-" + str(len(state.rooms))
                state.rooms[room] = sid
                state.sessions[sid] = dict(id=sid, app_id="desk", agent_id="lumi", topology="DIRECT",
                    external_session_key=room, viewer=dict(app_id="desk", user_id=user, actor_id=user,
                    actor_type="HUMAN"), agent_version=1, kind="TASK_SUBSESSION", dot_id="dot",
                    status="ACTIVE", lineage_revision=0, fork_point_seq_no=0)
                state.events[sid] = []
            sid = state.rooms[room]
            if not duplicate:
                first = len(state.events[sid]) + 1
                rows = [dict(id=f"{sid}-{i}", session_id=sid, seq_no=i, input_tokens=0, output_tokens=0,
                             cached_prompt_tokens=0, role="tool", modality="TOOL", text="internal tool result")
                        for i in range(first, first + 51)]
                rows[0].update(role="user", modality="TEXT", text=data["text"],
                               participant=data["participant"], external_message_id=message)
                rows[-1].update(role="assistant", modality="TEXT", text="Hello " + user,
                                participant=dict(actor_id="lumi", actor_type="AGENT",
                                                 reply_to_external_message_id=message))
                state.events[sid].extend(rows)
                state.sessions[sid].update(active_head_seq_no=first + 50, last_seq_no=first + 50)
                job = f"job-{len(state.runs)}"
                state.runs[job] = dict(id=job, session_id=sid, status="COMPLETED", dot_id="dot",
                    lease_epoch=1, checkpoint_step=1, created_at="now", updated_at="now",
                    trigger_external_message_id=message)
                state.receipts[room, message] = dict(event_id=rows[0]["id"], session_id=sid, seq_no=first,
                    delivery_mode="TRIGGER_RUN", run_id=job, stream_url="not-stored")
            if state.interrupt:
                state.interrupt = False
                return  # simulate loss after acceptance, before the receipt reaches the server
            return self.reply(dict(state.receipts[room, message], duplicate=duplicate), 202)
        if url.path.startswith("/v1/agent-api/triggers/"):
            tid = url.path.split("/")[4]
            trigger = state.triggers.get(tid)
            if not trigger or state.sessions[trigger["session_id"]]["viewer"]["user_id"] != user:
                return self.reply({}, 403)
            if self.command == "GET" and url.path == "/v1/agent-api/triggers/" + tid:
                return self.reply(trigger)
            if self.command == "POST" and url.path == f"/v1/agent-api/triggers/{tid}/event-status":
                data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                if set(data) != {"external_event_id", "include_review"} or data["include_review"] is not True:
                    return self.reply({}, 400)
                row = state.statuses.get((tid, data["external_event_id"]))
                if row == 503:
                    return self.reply({}, 503)
                if not row:
                    return self.reply({}, 404)
                if row.get("run_id") in state.reviews:
                    row = dict(row, review_state="REVIEWED")
                return self.reply(row)
        if url.path.startswith("/v1/agent-api/runs/"):
            run_id = url.path.split("/")[4]
            if self.command == "POST" and url.path == f"/v1/agent-api/runs/{run_id}/briefing-review":
                data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                state.review_posts.append((user, run_id, data))
                previous = state.reviews.get(run_id, {})
                if any(key in previous and previous[key] != value for key, value in data.items()):
                    return self.reply({}, 409)
                if run_id in state.closed and data.keys() - previous.keys():
                    return self.reply({}, 409)
                state.reviews[run_id] = {**previous, **data}
                if state.interrupt_review:
                    state.interrupt_review = False
                    return
                self.send_response(204)
                self.end_headers()
                return
            run = state.runs[run_id]
            if self.command == "GET" and url.path == "/v1/agent-api/runs/" + run_id:
                return self.reply(run)
            if self.command == "POST" and url.path == f"/v1/agent-api/runs/{run_id}/feedback":
                data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                state.votes.append((user, run_id, data))
                reason = data.get("reason")
                if state.ratings.setdefault(run_id, reason) != reason and "reason" in data:
                    return self.reply({}, 409)
                if state.interrupt_vote:
                    state.interrupt_vote = False
                    return
                self.send_response(204)
                self.end_headers()
                return
        if self.command == "GET" and url.path.startswith("/v1/agent-api/sessions/"):
            sid = url.path.split("/")[4]
            if state.sessions[sid]["viewer"]["user_id"] != user:
                return self.reply({}, 403)
            if url.path.endswith("/events"):
                params = dict(part.split("=") for part in url.query.split("&"))
                start, count = int(params["after_seq"]), int(params["limit"])
                state.reads.append(start)
                return self.reply(state.events[sid][start:start+count])
            return self.reply(state.sessions[sid])
        self.reply({}, 404)

    do_GET = do_POST = dispatch


class TestInbox(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.db = Path(folder.name) / "messages.db"
        self.alice, self.bob = secrets.token_hex(32), secrets.token_hex(32)
        self.body = {"request_id": "first", "text": "你好"}
        gw = self.gw = ThreadingHTTPServer(("127.0.0.1", 0), Gateway)
        gw.paths, gw.posts, gw.reads = [], [], []
        gw.sessions, gw.rooms, gw.events, gw.receipts = {}, {}, {}, {}
        gw.runs, gw.ratings, gw.votes, gw.interrupt_vote = {}, {}, [], False
        gw.uuid_rooms, gw.triggers, gw.statuses = False, {}, {}
        gw.reviews, gw.review_posts, gw.interrupt_review = {}, [], False
        gw.closed = set()
        gw.key, gw.interrupt = secrets.token_hex(32), False
        server = running(gw)
        self.gateway = server.__enter__()
        self.addCleanup(server.__exit__, None, None, None)

    def inbox(self):
        return Inbox(self.db, self.gateway, "desk", "lumi", self.gw.key, {"alice": self.alice, "bob": self.bob})

    def subscription(self, url):
        self.gw.uuid_rooms = True
        self.answer(url)
        sid = self.gw.rooms["desk:alice:case-1"]
        tid = str(uuid.uuid4())
        self.gw.triggers[tid] = dict(id=tid, session_id=sid, agent_id="lumi", kind="EVENT_STREAM",
                                     signed_events=False, revision=1, status="ACTIVE", created_at="now",
                                     updated_at="now", instruction="Private subscription text")
        return tid

    def published(self, inbox, url):
        trigger = self.subscription(url)
        sid = self.gw.triggers[trigger]["session_id"]
        # Frozen compatibility example from api/operation_id_test.go.
        run = "93682098-a13b-4af2-9349-ee45bd6046bc"
        event = "2b904c5b-3bfa-80a1-9028-21cebeda9993"
        self.gw.runs[run] = dict(id=run, session_id=sid, origin="PROACTIVE_EVENT_BATCH", run_kind="TURN",
                                 status="COMPLETED", checkpoint_step=23, dot_id="dot", lease_epoch=1,
                                 created_at="now", updated_at="now")
        self.gw.statuses[trigger, "external"] = dict(status="COMPLETED", run_id=run, batch_size=1, review_state="OPEN")
        inbox.register_event("alice", "case-1", trigger, "external", reference="change-1")
        self.brief(sid, event_id=event)
        self.brief(sid, event_id=str(uuid.uuid4()))  # Same text, later unrelated publication.
        batch, = call(url, self.alice, reviews=True)[1]["batches"]
        return run, batch["id"]

    def test_content_requires_the_exact_projected_message_and_original_room(self):
        inbox = self.inbox()
        with running(inbox) as url:
            run, batch = self.published(inbox, url)
            post = {"expected_decision": "publish", "content_verdict": "incorrect", "message_id": uuid.uuid4().hex}
            self.assertEqual(call(url, self.alice, review_id=batch)[0], 404)
            self.assertEqual(call(url, self.alice, post, review_id=batch)[0], 404)
            page = call(url, self.alice, query="?after=2")
            notice, later = page[1]["messages"]
            self.assertEqual(notice["text"], later["text"])
            self.assertEqual(call(url, self.alice, review_id=batch),
                             (200, dict(message_id=notice["id"], text=notice["text"])))
            post["message_id"] = notice["id"]
            self.assertEqual(call(url, self.alice, dict(post, message_id=later["id"]), review_id=batch)[0], 404)
            for user, slug in ((self.bob, "case-1"), (self.alice, "other")):
                self.assertEqual(call(url, user, self.body, slug=slug)[0], 202)
                self.assertEqual(call(url, user, slug=slug, review_id=batch)[0], 404)
                self.assertEqual(call(url, user, post, slug=slug, review_id=batch)[0], 404)
            for invalid in (
                dict(post, content_verdict=None), dict(post, content_verdict=""), dict(post, content_verdict=True),
                dict(post, content_verdict="bad"), dict(post, expected_decision="suppress"),
                dict(post, message_id=run), dict(post, run_id=run), dict(post, text="free text"),
                {"expected_decision": "publish", "content_verdict": "correct"},
                {"expected_decision": "publish", "message_id": notice["id"]},
            ):
                with self.subTest(invalid=invalid):
                    self.assertEqual(call(url, self.alice, invalid, review_id=batch)[0], 400)
            original = self.gw.runs[run]
            for change in (dict(session_id="foreign"), dict(id=str(uuid.uuid4())), dict(origin="USER_TURN"),
                           dict(run_kind="MEMORY_WEAVE"), dict(status="RUNNING"), dict(checkpoint_step=False),
                           dict(checkpoint_step=0), dict(checkpoint_step=22)):
                self.gw.runs[run] = dict(original, **change)
                with self.subTest(change=change):
                    self.assertIn(call(url, self.alice, post, review_id=batch)[0], (404, 502, 503))
            self.gw.runs[run] = original
            self.assertFalse(self.gw.review_posts)
            self.assertEqual(call(url, self.alice, post, review_id=batch), (204, None))
            self.assertEqual(self.gw.review_posts, [
                ("alice", run, {"expected_decision": "publish", "content_verdict": "incorrect"})])
            self.assertEqual(call(url, self.alice, query="?after=2"), page)
            self.gw.sessions[original["session_id"]]["viewer"]["user_id"] = "revoked"
            self.assertEqual(call(url, self.alice, review_id=batch)[0], 403)
            self.assertEqual(call(url, self.alice, post, review_id=batch)[0], 403)
            self.assertEqual(len(self.gw.review_posts), 1)

    def test_content_can_complete_a_decision_once_after_restart_and_lost_ack(self):
        inbox = self.inbox()
        decision = {"expected_decision": "publish"}
        with running(inbox) as url:
            run, batch = self.published(inbox, url)
            message = call(url, self.alice, query="?after=2")[1]["messages"][0]
            self.assertEqual(call(url, self.alice, decision, review_id=batch), (204, None))
            self.assertEqual(self.gw.reviews[run], decision)
        body = dict(decision, message_id=message["id"], content_verdict="correct")
        with running(self.inbox()) as url:
            batch_row, = call(url, self.alice, reviews=True)[1]["batches"]
            self.assertEqual(batch_row, dict(id=batch, references=["change-1"], actual_decision="publish",
                                             review_state="REVIEWED"))
            self.gw.closed.add(run)
            self.assertEqual(call(url, self.alice, body, review_id=batch)[0], 409)
            self.gw.closed.clear()
            self.gw.interrupt_review = True
            self.assertEqual(call(url, self.alice, body, review_id=batch)[0], 503)
        with running(self.inbox()) as url:
            self.gw.closed.add(run)
            self.assertEqual(call(url, self.alice, body, review_id=batch), (204, None))
            self.assertEqual(call(url, self.alice, decision, review_id=batch), (204, None))
            changed = dict(body, content_verdict="incorrect")
            self.assertEqual(call(url, self.alice, changed, review_id=batch)[0], 409)
            self.assertEqual(call(url, self.alice, {"expected_decision": "suppress"}, review_id=batch)[0], 409)
            self.assertEqual(self.gw.reviews, {run: dict(decision, content_verdict="correct")})
            self.assertFalse(self.gw.votes)
            self.assertEqual(call(url, self.alice, reviews=True)[1]["batches"], [batch_row])
        self.assertNotIn(b"content_verdict", self.db.read_bytes())

    def test_content_cli_uses_local_ids_and_skips_silent_batches(self):
        inbox = self.inbox()
        with running(inbox) as url:
            run, batch = self.published(inbox, url)
            message = call(url, self.alice, query="?after=2")[1]["messages"][0]
            env = {k: v for k, v in os.environ.items() if not k.startswith(("LAMP_", "DESK_"))}
            env.update(DESK_ALICE_TOKEN=self.alice, DESK_PORT=str(urlsplit(url).port))
            cli = [sys.executable, "-B", str(Path(__file__).with_name("client.py"))]
            preview = subprocess.check_output(cli + ["--show-briefing", batch], env=env, timeout=10)
            self.assertEqual(json.loads(preview), {"message_id": message["id"], "text": message["text"]})
            self.assertFalse(self.gw.review_posts)
            trigger, = self.gw.triggers
            self.gw.statuses[trigger, "unpublished"] = dict(status="COMPLETED_SUPPRESSED", run_id=str(uuid.uuid4()),
                                                           batch_size=1, review_state="OPEN")
            inbox.register_event("alice", "case-1", trigger, "unpublished", reference="change-2")
            silent = call(url, self.alice, reviews=True)[1]["batches"][-1]["id"]
            self.assertEqual(call(url, self.alice, review_id=silent)[0], 409)
            body = dict(expected_decision="publish", message_id=message["id"], content_verdict="incorrect")
            self.assertEqual(call(url, self.alice, body, review_id=silent)[0], 409)
            self.assertFalse(self.gw.review_posts)
            result = subprocess.check_output(cli + ["--review", batch, "--expect", "publish",
                                                   "--message-id", message["id"], "--content-verdict", "incorrect"],
                                             env=env, timeout=10)
            self.assertIn(b"accepted", result)
            self.assertEqual(self.gw.reviews, {run: dict(expected_decision="publish", content_verdict="incorrect")})

    def test_temporary_lookup_failure_hides_only_that_batch_and_never_authorizes_a_vote(self):
        inbox = self.inbox()
        with running(inbox) as url:
            trigger = self.subscription(url)
            for ref in ("a", "b", "c", "d"):
                self.gw.statuses[trigger, ref] = dict(status="COMPLETED_SUPPRESSED", run_id=str(uuid.uuid4()),
                                                       batch_size=1, review_state="OPEN")
                inbox.register_event("alice", "case-1", trigger, ref, reference=ref)
            page = call(url, self.alice, reviews=True)[1]
            first, second, third, fourth = page["batches"]
            saved = {key: self.gw.statuses[trigger, key] for key in ("b", "d")}
            for key in saved:
                self.gw.statuses[trigger, key] = 503
            self.assertEqual(call(url, self.alice, reviews=True),
                             (200, dict(batches=[first, third], cursor=4, more=False, retry_after_cursor=1)))
            self.assertEqual(call(url, self.alice, {"expected_decision": "publish"}, review_id=second["id"]),
                             (503, {"error": "temporarily_unavailable"}))
            self.assertFalse(self.gw.review_posts)
            for key, value in saved.items():
                self.gw.statuses[trigger, key] = value
            self.assertEqual(call(url, self.alice, query="?after=1", reviews=True),
                             (200, dict(batches=[second, third, fourth], cursor=4, more=False)))
            self.gw.statuses[trigger, "e"] = dict(status="BUFFERED")
            inbox.register_event("alice", "case-1", trigger, "e", reference="e")
            self.gw.statuses[trigger, "e"] = 503
            self.assertEqual(call(url, self.alice, query="?after=4", reviews=True),
                             (200, dict(batches=[], cursor=4, more=False, retry_after_cursor=4)))
            self.gw.statuses[trigger, "e"] = dict(status="COMPLETED", run_id=str(uuid.uuid4()),
                                                   batch_size=1, review_state="OPEN")
            fresh = call(url, self.alice, query="?after=4", reviews=True)[1]
            self.assertNotIn("retry_after_cursor", fresh)
            self.assertEqual(fresh["batches"][0]["references"], ["e"])

    def test_silent_batch_waits_for_every_reference_and_recovers_a_lost_review(self):
        inbox = self.inbox()
        run = str(uuid.uuid4())
        receipt = dict(status="COMPLETED_SUPPRESSED", run_id=run, batch_size=2, review_state="OPEN")
        expected = {"expected_decision": "publish"}
        empty = (200, dict(batches=[], cursor=0, more=False))
        with running(inbox) as url:
            trigger = self.subscription(url)
            before = call(url, self.alice)
            self.gw.statuses[trigger, "external-a"] = dict(status="BUFFERED")
            inbox.register_event("alice", "case-1", trigger, "external-a", reference="change-1")
            self.assertEqual(call(url, self.alice, reviews=True), empty)
            self.gw.statuses[trigger, "external-a"] = receipt
            self.assertEqual(call(url, self.alice, reviews=True), empty)
            # Retrying a receipt, even with a new reference, cannot fill a missing slot.
            inbox.register_event("alice", "case-1", trigger, "external-a", reference="change-1")
            with self.assertRaises(Problem) as err:
                inbox.register_event("alice", "case-1", trigger, "external-a", reference="change-2")
            self.assertEqual(err.exception.status, 409)
            self.assertEqual(call(url, self.alice, reviews=True), empty)
        inbox = self.inbox()
        with running(inbox) as url:
            self.gw.statuses[trigger, "external-b"] = receipt
            with self.assertRaises(Problem) as err:
                inbox.register_event("alice", "case-1", trigger, "external-b", reference="change-1")
            self.assertEqual(err.exception.status, 409)
            inbox.register_event("alice", "case-1", trigger, "external-b", reference="change-2")
            status, page = call(url, self.alice, reviews=True)
            self.assertEqual((status, page["cursor"], page["more"]), (200, 1, False))
            batch, = page["batches"]
            key = batch["id"]
            self.assertRegex(key, r"^[a-f0-9]{32}$")
            self.assertEqual(batch, dict(id=key, references=["change-1", "change-2"],
                                         actual_decision="suppress", review_state="OPEN"))
            for hidden in (trigger, run, "external-a", "external-b", "Private subscription text"):
                self.assertNotIn(hidden, json.dumps(page))
            self.assertEqual(call(url, self.alice), before)
            self.assertEqual(self.gw.review_posts, [])
            self.gw.interrupt_review = True
            self.assertEqual(call(url, self.alice, expected, review_id=key)[0], 503)
        with running(self.inbox()) as url:
            batch["review_state"] = "REVIEWED"
            self.assertEqual(call(url, self.alice, reviews=True), (200, page))
            self.assertEqual(call(url, self.alice, expected, review_id=key), (204, None))
            self.assertEqual(call(url, self.alice, {"expected_decision": "suppress"}, review_id=key)[0], 409)
            self.assertEqual(self.gw.reviews, {run: expected})
            self.assertEqual(self.gw.review_posts[0], ("alice", run, expected))
            self.assertEqual(call(url, self.alice), before)
            self.assertEqual(self.gw.votes, [])
        raw = self.db.read_bytes()
        for hidden in (self.alice, self.bob, self.gw.key, "Private subscription text", "expected_decision"):
            self.assertNotIn(hidden.encode(), raw)

    def test_published_batch_rechecks_owner_room_subscription_and_review_state(self):
        inbox = self.inbox()
        run = str(uuid.uuid4())
        receipt = dict(status="COMPLETED", run_id=run, batch_size=1, review_state="INELIGIBLE")
        vote = {"expected_decision": "suppress"}
        with running(inbox) as url:
            trigger = self.subscription(url)
            self.gw.statuses[trigger, "external"] = receipt
            self.assertEqual(call(url, self.bob, self.body)[0], 202)
            self.assertEqual(call(url, self.alice, self.body, slug="other")[0], 202)
            with self.assertRaises(Problem) as err:
                inbox.register_event("alice", "other", trigger, "external", reference="change-1")
            self.assertEqual(err.exception.status, 403)
            inbox.register_event("alice", "case-1", trigger, "external", reference="change-1")
            batch, = call(url, self.alice, reviews=True)[1]["batches"]
            key = batch["id"]
            self.assertEqual(batch["actual_decision"], "publish")
            for token, slug in ((self.bob, "case-1"), (self.alice, "other")):
                self.assertEqual(call(url, token, slug=slug, reviews=True)[1]["batches"], [])
                self.assertEqual(call(url, token, vote, slug=slug, review_id=key)[0], 404)
            for state in ("INELIGIBLE", "CLOSED"):
                receipt["review_state"] = state
                self.assertEqual(call(url, self.alice, reviews=True)[1]["batches"][0]["review_state"], state)
                self.assertEqual(call(url, self.alice, vote, review_id=key)[0], 409)
            receipt["review_state"] = "OPEN"
            for invalid in ({}, dict(vote, run_id=run), dict(vote, trigger_id=trigger),
                            dict(vote, actual_decision="publish"), {"expected_decision": "unknown"}):
                self.assertEqual(call(url, self.alice, invalid, review_id=key)[0], 400)
            self.assertEqual(call(url, self.alice, vote, review_id=run)[0], 404)
            self.assertEqual(call(url, self.alice, reviews=True, query="?trigger_id=" + trigger)[0], 400)
            receipt["run_id"] = str(uuid.uuid4())
            self.assertEqual(call(url, self.alice, vote, review_id=key)[0], 502)
            receipt["run_id"] = run
            self.assertEqual(self.gw.review_posts, [])
            self.assertEqual(call(url, self.alice, vote, review_id=key), (204, None))
            self.gw.sessions[self.gw.rooms["desk:alice:case-1"]]["viewer"]["user_id"] = "revoked"
            self.assertEqual(call(url, self.alice, reviews=True)[0], 403)
            self.assertEqual(call(url, self.alice, vote, review_id=key)[0], 403)
            self.assertEqual(len(self.gw.review_posts), 1)

    def test_review_cursor_advances_only_for_complete_decisions(self):
        inbox = self.inbox()
        with running(inbox) as url:
            trigger = self.subscription(url)
            for status in ("FAILED", "CANCELED", "RUNNING", "QUARANTINED_POISON_PILL"):
                self.gw.statuses[trigger, status] = dict(status=status, run_id=str(uuid.uuid4()), batch_size=1)
                inbox.register_event("alice", "case-1", trigger, status, reference=status)
            self.assertEqual(call(url, self.alice, reviews=True)[1]["batches"], [])
            for i in range(REVIEW_PAGE + 1):
                event = f"e-{i}"
                self.gw.statuses[trigger, event] = dict(status="COMPLETED", run_id=str(uuid.uuid4()),
                                                       batch_size=1, review_state="OPEN")
                inbox.register_event("alice", "case-1", trigger, event, reference=f"change-{i}")
            first = call(url, self.alice, reviews=True)[1]
            self.assertEqual((len(first["batches"]), first["cursor"], first["more"]), (REVIEW_PAGE, REVIEW_PAGE, True))
            last = call(url, self.alice, reviews=True, query=f"?after={REVIEW_PAGE}")[1]
            self.assertEqual((last["cursor"], last["more"]), (REVIEW_PAGE + 1, False))
            self.assertEqual(last["batches"][0]["references"], [f"change-{REVIEW_PAGE}"])
            self.gw.statuses[trigger, "RUNNING"].update(status="COMPLETED_SUPPRESSED", review_state="OPEN")
            newer = call(url, self.alice, reviews=True, query=f"?after={REVIEW_PAGE + 1}")[1]
            self.assertEqual(newer["batches"][0]["references"], ["RUNNING"])

    def test_cli_reviews_a_complete_batch_without_platform_credentials(self):
        inbox = self.inbox()
        run = str(uuid.uuid4())
        with running(inbox) as url:
            trigger = self.subscription(url)
            receipt = dict(status="COMPLETED_SUPPRESSED", run_id=run, batch_size=2, review_state="OPEN")
            self.gw.statuses[trigger, "a"] = receipt
            self.gw.statuses[trigger, "b"] = dict(receipt, status="COMPLETED")
            inbox.register_event("alice", "case-1", trigger, "a", reference="order-1")
            with self.assertRaises(Problem) as err:
                inbox.register_event("alice", "case-1", trigger, "b", reference="order-2")
            self.assertEqual(err.exception.status, 502)
            self.assertEqual(call(url, self.alice, reviews=True)[1]["batches"], [])
            self.gw.statuses[trigger, "b"] = receipt
            with ThreadPoolExecutor(max_workers=3) as pool:
                list(pool.map(lambda _: inbox.register_event("alice", "case-1", trigger, "b", reference="order-2"),
                              range(3)))
            env = {k: v for k, v in os.environ.items() if not k.startswith(("LAMP_", "DESK_"))}
            env.update(DESK_ALICE_TOKEN=self.alice, DESK_PORT=str(urlsplit(url).port))
            cli = [sys.executable, "-B", str(Path(__file__).with_name("client.py"))]
            output = subprocess.check_output(cli + ["--reviews"], env=env, timeout=10)
            batch, = json.loads(output)["batches"]
            self.assertEqual(batch["references"], ["order-1", "order-2"])
            self.assertEqual(self.gw.review_posts, [])
            receipt.pop("review_state")
            self.assertEqual(call(url, self.alice, reviews=True)[0], 502)
            receipt["review_state"] = "OPEN"
            result = subprocess.check_output(cli + ["--review", batch["id"], "--expect", "publish"],
                                             env=env, timeout=10)
            self.assertIn(b"accepted", result)
            self.assertEqual(self.gw.review_posts, [("alice", run, {"expected_decision": "publish"})])

    def test_lost_receipt_and_restart(self):
        self.gw.interrupt = True
        with running(self.inbox()) as url:
            self.assertEqual(call(url, self.alice, self.body)[0], 503)
        with running(self.inbox()) as url:
            status, saved = call(url, self.alice, self.body)
            self.assertEqual(status, 202)
            self.assertEqual(self.gw.posts[0], self.gw.posts[1])
            self.assertEqual(call(url, self.alice, self.body), (202, saved))
            self.assertEqual(call(url, self.alice, dict(self.body, text="changed"))[0], 409)
            self.assertEqual(len(self.gw.posts), 2)
            first = call(url, self.alice)[1]
            self.assertEqual(first["messages"][0]["id"], saved["message_id"])
            self.assertEqual((first["cursor"], first["more"]), (1, True))
        with running(self.inbox()) as url:
            second = call(url, self.alice, query="?after=1")[1]
            self.assertEqual((second["cursor"], second["more"]), (2, False))
            self.assertEqual(second["messages"][0]["reply_to"], saved["message_id"])
            self.assertEqual(call(url, self.alice)[1]["messages"], first["messages"] + second["messages"])
            self.assertEqual(self.gw.reads, [0, 50])
        raw = self.db.read_bytes()
        for forbidden in (self.alice, self.bob, self.gw.key, "internal tool result", "not-stored"):
            self.assertNotIn(forbidden.encode(), raw)

    def test_account_room_and_concurrent_retry(self):
        with running(self.inbox()) as url:
            self.assertEqual(call(url, "unknown")[0], 401)
            self.assertEqual(call(url, self.alice, dict(self.body, user_id="bob"))[0], 400)
            self.assertEqual(self.gw.paths, [])
            with ThreadPoolExecutor(max_workers=4) as pool:
                sent = list(pool.map(lambda _: call(url, self.alice, self.body), range(4)))
            self.assertEqual(sent, [sent[0]] * 4)
            self.assertEqual(sent[0][0], 202)
            self.assertEqual(len(self.gw.posts), 1)
            self.assertEqual(call(url, self.bob)[1]["messages"], [])
            self.assertEqual(call(url, self.alice, slug="other")[1]["messages"], [])
            self.assertNotEqual(call(url, self.bob, self.body)[1], sent[0][1])
            self.assertNotEqual(call(url, self.alice, self.body, slug="other")[1], sent[0][1])
            self.assertEqual(len(self.gw.rooms), 3)
            self.assertEqual(call(url, self.alice, query="?after=300")[0], 409)

    def test_client_requires_only_a_local_login_and_port(self):
        with running(self.inbox()) as url:
            env = {k: v for k, v in os.environ.items() if not k.startswith(("LAMP_", "DESK_"))}
            env.update(DESK_ALICE_TOKEN=self.alice, DESK_PORT=str(urlsplit(url).port))
            cli = [sys.executable, "-B", str(Path(__file__).with_name("client.py"))]
            output = subprocess.check_output(cli + ["--request-id", "plan-1", "--text", "Plan"], env=env, timeout=10)
            answer = subprocess.check_output(cli + ["--after", "1"], env=env, timeout=10)
            self.assertEqual(len(output.splitlines()), 2)
            self.assertEqual(json.loads(answer), json.loads(output.splitlines()[1]))
            self.assertEqual(json.loads(answer)["text"], "Hello alice")
            self.assertEqual(self.gw.votes, [])
            result = subprocess.check_output(cli + ["--negative", json.loads(answer)["id"], "--reason", "wrong_tool"],
                                             env=env, timeout=10)
            self.assertIn(b"accepted", result)
            self.assertEqual(self.gw.votes, [("alice", "job-0", {"rating": "negative", "reason": "wrong_tool"})])

    def test_two_identical_replies_in_one_room_keep_their_own_runs(self):
        with running(self.inbox()) as url:
            first = self.answer(url)
            self.assertEqual(call(url, self.alice, dict(self.body, request_id="second"))[0], 202)
            self.assertEqual(call(url, self.alice, query="?after=2")[1]["cursor"], 3)
            second = call(url, self.alice, query="?after=3")[1]["messages"][0]
            self.assertEqual(first["text"], second["text"])
            self.assertNotEqual(first["id"], second["id"])
            vote = {"rating": "negative"}
            self.assertEqual(call(url, self.alice, vote, feedback_id=first["id"])[0], 204)
            self.assertEqual(call(url, self.alice, dict(vote, reason="wrong_tool"), feedback_id=first["id"])[0], 409)
            self.assertEqual(call(url, self.alice, dict(vote, reason="incorrect_answer"),
                                  feedback_id=second["id"])[0], 204)
            self.assertEqual(self.gw.ratings, {"job-0": None, "job-1": "incorrect_answer"})

    def answer(self, url):
        status, sent = call(url, self.alice, self.body)
        self.assertEqual(status, 202)
        self.assertEqual(call(url, self.alice)[1]["cursor"], 1)
        reply = call(url, self.alice, query="?after=1")[1]["messages"][0]
        self.assertEqual(reply["reply_to"], sent["message_id"])
        self.assertNotIn("run_id", reply)
        return reply

    def brief(self, sid="session-0", event_id="dispatch-A", text="Dispatch moved to 16:30"):
        rows = self.gw.events[sid]
        rows.append(dict(id=event_id, session_id=sid, seq_no=len(rows) + 1, role="assistant", modality="TEXT",
                         text=text, participant=dict(actor_id="lumi", actor_type="AGENT"), proactive=True,
                         external_message_id="lamp:event:" + event_id, bot_hop_count=1,
                         input_tokens=0, output_tokens=0, cached_prompt_tokens=0))
        self.gw.sessions[sid].update(active_head_seq_no=len(rows), last_seq_no=len(rows))
        return rows[-1]

    def test_briefings_are_private_stable_and_cannot_be_rated(self):
        with running(self.inbox()) as url:
            reply = self.answer(url)
            self.assertEqual((reply["kind"], reply["proactive"]), ("reply", False))
            self.assertEqual(call(url, self.alice, dict(self.body, proactive=True))[0], 400)
            first = self.brief()
            self.brief()  # Same Gateway event observed twice.
            self.brief(event_id="dispatch-B")  # Same text, separate notice.
            with ThreadPoolExecutor(max_workers=4) as pool:
                pages = list(pool.map(lambda _: call(url, self.alice, query="?after=2"), range(4)))
            self.assertEqual(pages, [pages[0]] * 4)
            status, page = pages[0]
            self.assertEqual((status, page["cursor"], page["more"]), (200, 4, False))
            a, b = page["messages"]
            self.assertNotEqual(a["id"], b["id"])
            for pos, item in enumerate(page["messages"], 3):
                self.assertRegex(item["id"], r"^[0-9a-f]{32}$")
                self.assertEqual(item, dict(position=pos, id=item["id"], kind="briefing", role="assistant",
                                            proactive=True, reply_to=None, text=first["text"]))
                self.assertEqual(call(url, self.alice, {"rating": "negative"}, feedback_id=item["id"])[0], 404)
            self.assertFalse(any("/runs/" in path for path in self.gw.paths))
            self.assertEqual(self.gw.votes, [])
            # Same slug across customers, different slug for the same customer.
            for token, slug in ((self.bob, "case-1"), (self.alice, "second")):
                self.assertEqual(call(url, token, self.body, slug=slug)[0], 202)
                self.assertEqual(call(url, token, slug=slug)[1]["cursor"], 1)
                other = call(url, token, slug=slug, query="?after=1")[1]
                self.assertEqual((other["cursor"], other["more"]), (2, False))
                sid = self.gw.rooms["desk:bob:case-1" if token == self.bob else "desk:alice:second"]
                self.brief(sid, text="Separate delivery")
                notice, = call(url, token, slug=slug, query="?after=2")[1]["messages"]
                self.assertEqual(notice["text"], "Separate delivery")
                self.assertNotIn(notice["id"], (a["id"], b["id"]))
        with running(self.inbox()) as url:
            self.assertEqual(call(url, self.alice, query="?after=2"), (200, page))
            self.gw.sessions["session-0"]["viewer"]["user_id"] = "revoked"
            self.assertEqual(call(url, self.alice, query="?after=2")[0], 403)

    def test_briefing_needs_an_unambiguous_service_event(self):
        with running(self.inbox()) as url:
            reply = self.answer(url)
            self.brief(event_id="unmarked").pop("proactive")
            self.brief()
            event = self.brief(event_id="dispatch-B")
            actor, good = event["participant"], event.copy()
            for change in (dict(role="user"), dict(modality="TOOL"), dict(proactive="true"),
                           dict(session_id="session-1"), dict(external_message_id="unrelated"),
                           dict(personal_pulse=True), dict(source_session_id="source"), dict(run_id="job-0"),
                           dict(participant=dict(actor, actor_id="other")), dict(participant=dict(actor, actor_type="HUMAN")),
                           dict(participant=dict(actor, reply_to_external_message_id=reply["reply_to"])),
                           dict(id="dispatch-A", external_message_id="lamp:event:dispatch-A", text="Changed")):
                with self.subTest(change=change):
                    event.clear()
                    event.update(good, **change)
                    self.assertEqual(call(url, self.alice, query="?after=2")[0], 502)
                    with closing(sqlite3.connect(self.db)) as db:
                        self.assertEqual(db.execute("SELECT source,visible FROM checkpoints").fetchone(), (51, 2))
                        self.assertEqual(db.execute("SELECT count(*) FROM messages").fetchone()[0], 2)
            event.clear()
            event.update(good)
            page = call(url, self.alice, query="?after=2")[1]
            self.assertEqual([row["kind"] for row in page["messages"]], ["briefing", "briefing"])
            self.assertEqual(page["cursor"], 4)

    def test_legacy_checkpoint_backfills_only_omitted_briefings_across_restarts(self):
        with running(self.inbox()) as url:
            answer = self.answer(url)
            previous = call(url, self.alice)[1]["messages"]
            older = self.brief()
            self.brief(event_id="dispatch-B", text="New dispatch")
        # Recreate a pre-upgrade DB whose checkpoint passed the first
        # briefing without displaying it. The next one has not been read.
        with closing(sqlite3.connect(self.db)) as db:
            db.executescript("""
                ALTER TABLE messages RENAME TO tmp_messages;
                ALTER TABLE checkpoints RENAME TO tmp_checkpoints;
            """ + SCHEMA + """
                INSERT INTO messages SELECT room,position,id,event,role,body,reply_to FROM tmp_messages;
                INSERT INTO checkpoints SELECT room,session,52,visible FROM tmp_checkpoints;
                DROP TABLE tmp_messages;
                DROP TABLE tmp_checkpoints;
                PRAGMA user_version=0;
            """)
        self.gw.reads.clear()
        with running(self.inbox()) as url:
            self.assertEqual(call(url, self.alice, query="?after=2"), (200, dict(messages=[], cursor=2, more=True)))
            older["session_id"] = "session-1"
            self.assertEqual(call(url, self.alice, query="?after=2")[0], 502)
            older["session_id"] = "session-0"
        with running(self.inbox()) as url:
            info = self.gw.sessions["session-0"]
            info["active_head_seq_no"] = 51
            self.assertEqual(call(url, self.alice, query="?after=2")[0], 502)
            info["active_head_seq_no"] = 53
            recovered = call(url, self.alice, query="?after=2")[1]
            self.assertEqual((recovered["cursor"], recovered["more"]), (3, True))
            self.assertEqual(recovered["messages"][0]["text"], older["text"])
        with running(self.inbox()) as url:
            fresh = call(url, self.alice, query="?after=3")[1]
            self.assertEqual((fresh["cursor"], fresh["more"]), (4, False))
            self.assertEqual(fresh["messages"][0]["text"], "New dispatch")
            self.assertEqual(call(url, self.alice)[1]["messages"], previous + recovered["messages"] + fresh["messages"])
            self.assertEqual(call(url, self.alice, {"rating": "negative"}, feedback_id=answer["id"])[0], 204)
            self.assertEqual(self.gw.reads, [0, 50, 50, 52])

    def test_feedback_lost_ack_restart_conflict_and_revocation(self):
        rating = {"rating": "negative", "reason": "missed_context"}
        with running(self.inbox()) as url:
            answer = self.answer(url)["id"]
            self.gw.interrupt_vote = True
            self.assertEqual(call(url, self.alice, rating, feedback_id=answer)[0], 503)
        with running(self.inbox()) as url:
            self.assertEqual(call(url, self.alice, rating, feedback_id=answer), (204, None))
            self.assertEqual(call(url, self.alice, {"rating": "negative"}, feedback_id=answer), (204, None))
            self.assertEqual(call(url, self.alice, dict(rating, reason="slow_response"), feedback_id=answer)[0], 409)
            self.assertEqual(self.gw.ratings, {"job-0": "missed_context"})
            self.assertEqual(self.gw.votes[2][2], {"rating": "negative"})
            self.gw.sessions["session-0"]["viewer"]["user_id"] = "revoked"
            self.assertEqual(call(url, self.alice, rating, feedback_id=answer)[0], 403)
            self.assertEqual(len(self.gw.votes), 4)
        self.assertNotIn(b"missed_context", self.db.read_bytes())

    def test_feedback_requires_the_authenticated_owners_answer_and_matching_receipt(self):
        vote = {"rating": "negative", "reason": "incomplete_task"}
        with running(self.inbox()) as url:
            reply = self.answer(url)
            answer = reply["id"]
            self.assertEqual(call(url, self.bob, self.body)[0], 202)
            self.assertEqual(call(url, self.alice, self.body, slug="other")[0], 202)
            self.assertEqual(call(url, self.alice, vote, feedback_id=reply["reply_to"])[0], 404)
            self.assertEqual(call(url, self.bob, vote, feedback_id=answer)[0], 404)
            self.assertEqual(call(url, self.alice, vote, slug="other", feedback_id=answer)[0], 404)
            for body in (dict(vote, run_id="job-0"), dict(vote, reason=None), dict(vote, reason="other"),
                         dict(vote, rating="positive"), dict(vote, text="feedback text"), {}):
                self.assertEqual(call(url, self.alice, body, feedback_id=answer)[0], 400)
            run = self.gw.runs["job-0"]
            run["status"] = "RUNNING"
            self.assertEqual(call(url, self.alice, vote, feedback_id=answer)[0], 409)
            run.update(status="COMPLETED", trigger_external_message_id="different-request")
            self.assertEqual(call(url, self.alice, vote, feedback_id=answer)[0], 502)
            run.update(trigger_external_message_id=reply["reply_to"], session_id="session-1")
            self.assertEqual(call(url, self.alice, vote, feedback_id=answer)[0], 502)
            self.assertEqual(self.gw.votes, [])

    def test_older_inboxes_keep_messages_without_inventing_a_run_link(self):
        with running(self.inbox()) as url:
            reply = self.answer(url)
        # Earlier inboxes had no run_links table.
        with closing(sqlite3.connect(self.db)) as db:
            db.execute("DROP TABLE run_links")
        with running(self.inbox()) as url:
            self.assertEqual(call(url, self.alice)[1]["messages"][-1], reply)
            status, error = call(url, self.alice, {"rating": "negative"}, feedback_id=reply["id"])
            self.assertEqual((status, error), (409, {"error": "missing_run_receipt"}))
            self.assertEqual(self.gw.votes, [])

    def test_reject_wrong_session_without_advancing_and_recheck_before_returning_cache(self):
        with running(self.inbox()) as url:
            self.assertEqual(call(url, self.alice, self.body)[0], 202)
            row = self.gw.events["session-0"][1]
            row["session_id"] = "other"
            self.assertEqual(call(url, self.alice)[0], 502)
            with closing(sqlite3.connect(self.db)) as db:
                self.assertEqual(db.execute("SELECT source,visible FROM checkpoints").fetchone(), (0, 0))
                self.assertEqual(db.execute("SELECT count(*) FROM messages").fetchone()[0], 0)
            row["session_id"] = "session-0"
            self.assertEqual(call(url, self.alice)[1]["cursor"], 1)
            self.gw.sessions["session-0"]["viewer"]["actor_id"] = "bob"
            self.assertEqual(call(url, self.alice)[0], 502)
            self.gw.sessions["session-0"]["viewer"]["user_id"] = "bob"
            self.assertEqual(call(url, self.alice)[0], 403)


if __name__ == "__main__":
    unittest.main()
