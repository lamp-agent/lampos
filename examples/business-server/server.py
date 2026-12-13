"""A small, single-process customer inbox using only the public LampOS SDK."""
from __future__ import annotations

import hashlib
import hmac
import json
import os
import re
import sqlite3
import sys
import threading
import time
import uuid
from contextlib import closing
from http.client import HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "sdk" / "python"))
from lampos_sdk import FEEDBACK_REASONS, LamposBusinessClient, LamposError

PAGE = 50
REVIEW_PAGE = 8
SLUG = r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}"
SCHEMA = """
CREATE TABLE IF NOT EXISTS requests (
    room TEXT, request TEXT, digest TEXT, message TEXT UNIQUE, event TEXT,
    PRIMARY KEY (room, request)
);
CREATE TABLE IF NOT EXISTS run_links (
    message TEXT PRIMARY KEY, run TEXT NOT NULL UNIQUE
);
CREATE TABLE IF NOT EXISTS checkpoints (
    room TEXT PRIMARY KEY, session TEXT UNIQUE, source INTEGER DEFAULT 0, visible INTEGER DEFAULT 0
);
CREATE TABLE IF NOT EXISTS messages (
    room TEXT, position INTEGER, id TEXT UNIQUE, event TEXT, role TEXT, body TEXT, reply_to TEXT,
    PRIMARY KEY (room, position), UNIQUE (room, event)
);
CREATE TABLE IF NOT EXISTS review_events (
    room TEXT NOT NULL, reference TEXT NOT NULL, trigger_id TEXT NOT NULL, event_id TEXT NOT NULL,
    checked INTEGER, run TEXT, PRIMARY KEY (room, reference), UNIQUE (room, trigger_id, event_id)
);
CREATE INDEX IF NOT EXISTS review_pending ON review_events(room, run, checked);
CREATE TABLE IF NOT EXISTS review_batches (
    room TEXT NOT NULL, run TEXT NOT NULL, trigger_id TEXT NOT NULL,
    size INTEGER NOT NULL, decision TEXT NOT NULL, id TEXT NOT NULL UNIQUE, position INTEGER,
    PRIMARY KEY (room, run), UNIQUE (room, position)
);
"""


class Problem(Exception):
    def __init__(self, status, code):
        self.status, self.code = status, code


def require(condition):
    if not condition:
        raise Problem(502, "inconsistent_gateway_response")


def initialize(conn):
    conn.executescript(SCHEMA)
    with conn:
        conn.execute("BEGIN IMMEDIATE")
        version = conn.execute("PRAGMA user_version").fetchone()[0]
        if version == 0:
            conn.execute("""ALTER TABLE messages ADD COLUMN proactive INTEGER NOT NULL DEFAULT 0
                            CHECK (proactive=0 OR (proactive=1 AND role='assistant' AND reply_to IS NULL))""")
            conn.execute("ALTER TABLE checkpoints ADD COLUMN briefing_scan INTEGER")
            # An older reader may already have passed a briefing. Keep its
            # source watermark and all client positions intact during repair.
            conn.execute("UPDATE checkpoints SET briefing_scan=0 WHERE source>0")
            conn.execute("PRAGMA user_version=1")
        elif version != 1:
            raise ValueError("Unsupported inbox database version.")


DECISIONS = {"COMPLETED": "publish", "COMPLETED_SUPPRESSED": "suppress"}


def published_message(db, sdk, room, session, run_id):
    """Resolve a completed batch to its exact, already projected inbox message."""
    run = sdk.get_run(run_id)
    step = run["checkpoint_step"]
    require(run["id"] == run_id and run["session_id"] == session
            and run.get("origin") == "PROACTIVE_EVENT_BATCH" and run.get("run_kind") == "TURN"
            and run["status"] == "COMPLETED" and type(step) is int and step > 0)
    # api.RunEventID(run_id, step, 0) is the immutable publication receipt
    # checked by the Gateway. Never correlate by content or message order.
    parts = ["run-event", run_id, str(step), "0"]
    digest = bytearray(hashlib.sha256(json.dumps(parts, separators=(",", ":")).encode()).digest()[:16])
    digest[6] = (digest[6] & 15) | 128
    digest[8] = (digest[8] & 63) | 128
    event = str(uuid.UUID(bytes=bytes(digest)))
    row = db.execute("""SELECT id,body FROM messages WHERE room=? AND event=?
                        AND role='assistant' AND proactive=1 AND reply_to IS NULL""", (room, event)).fetchone()
    if not row:
        raise Problem(404, "briefing_not_found")
    return {"message_id": row[0], "text": row[1]}


def record_status(db, room, reference, trigger, event, receipt):
    """Commit one authenticated receipt. Only complete batches get a display position."""
    with db:
        db.execute("""INSERT INTO review_events(room,reference,trigger_id,event_id) VALUES (?,?,?,?)
                      ON CONFLICT DO NOTHING""", (room, reference, trigger, event))
        row = db.execute("SELECT trigger_id,event_id,run FROM review_events WHERE room=? AND reference=?",
                         (room, reference)).fetchone()
        if not row or row[:2] != (trigger, event):
            raise Problem(409, "event_reference_reused")
        status = receipt["status"]
        if status not in DECISIONS:
            require(row[2] is None)
            # Canceled and failed runs have no review. Rotate other receipts so
            # a long-running batch cannot monopolize the next refresh.
            stopped = status in ("CANCELED", "FAILED", "QUARANTINED_POISON_PILL")
            db.execute("UPDATE review_events SET checked=? WHERE room=? AND reference=?",
                       (None if stopped else time.time_ns(), room, reference))
            return
        run, size, decision = receipt["run_id"], receipt["batch_size"], DECISIONS[status]
        require(row[2] in (None, run) and 1 <= size <= 32)
        db.execute("""INSERT INTO review_batches(room,run,trigger_id,size,decision,id) VALUES (?,?,?,?,?,?)
                      ON CONFLICT(room,run) DO NOTHING""", (room, run, trigger, size, decision, uuid.uuid4().hex))
        saved = db.execute("SELECT trigger_id,size,decision FROM review_batches WHERE room=? AND run=?",
                           (room, run)).fetchone()
        require(saved == (trigger, size, decision))
        db.execute("UPDATE review_events SET run=? WHERE room=? AND reference=?", (run, room, reference))
        count = db.execute("SELECT count(*) FROM review_events WHERE room=? AND run=?", (room, run)).fetchone()[0]
        require(count <= size)
        if count == size:
            db.execute("""UPDATE review_batches SET position=(
                          SELECT coalesce(max(position),0)+1 FROM review_batches WHERE room=?)
                          WHERE room=? AND run=? AND position IS NULL""", (room, room, run))


class Inbox:
    def __init__(self, db: Path, gateway: str, app_id: str, agent: str, key: str, accounts: dict[str, str]):
        if (not app_id or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", agent) or not accounts
                or len(set(accounts.values())) != len(accounts)
                or any(not re.fullmatch(SLUG, owner) or not re.fullmatch(r"[A-Za-z0-9_-]{32,256}", token)
                       or token == key for owner, token in accounts.items())):
            raise ValueError("Invalid application or demo account settings.")
        self.db, self.app_id, self.agent = db, app_id, agent
        self.clients = [(f"Bearer {token}", owner, LamposBusinessClient(
            gateway, app_key=key, user_id=owner, timeout=8)) for owner, token in accounts.items()]
        # Serialize a room's requests, never hold a SQLite transaction over HTTP.
        self.locks = [threading.Lock() for _ in range(32)]
        db.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        with closing(sqlite3.connect(db)) as conn:
            initialize(conn)

    def authenticate(self, headers):
        values = headers.get_all("Authorization", [])
        if len(values) == 1 and values[0].isascii():
            for bearer, owner, sdk in self.clients:
                if hmac.compare_digest(bearer, values[0]):
                    return owner, sdk
        raise Problem(401, "sign_in_required")

    def room_key(self, owner, slug):
        # DIRECT rooms are private to one authenticated account. The same
        # public room name can safely be used by two different customers.
        external = f"desk:{owner}:{slug}"
        return external, json.dumps([self.app_id, self.agent, external])

    def register_event(self, owner, slug, trigger_id, external_event_id, *, reference):
        """Backend-only hook after push_event. The customer never supplies these IDs."""
        sdk = next((client for _, user, client in self.clients if user == owner), None)
        if not sdk or not re.fullmatch(SLUG, slug) or not re.fullmatch(SLUG, reference):
            raise ValueError("Expected a configured owner, room and local event reference.")
        external, room = self.room_key(owner, slug)
        with self.locks[hash(room) % len(self.locks)], closing(sqlite3.connect(self.db)) as db:
            checkpoint = db.execute("SELECT session FROM checkpoints WHERE room=?", (room,)).fetchone()
            if not checkpoint:
                raise Problem(404, "room_not_found")
            self.authorize(sdk, owner, external, checkpoint[0])
            trigger = sdk.get_event_trigger(trigger_id)
            if trigger["session_id"] != checkpoint[0] or trigger["agent_id"] != self.agent:
                raise Problem(403, "wrong_subscription")
            receipt = sdk.get_event_status(trigger["id"], external_event_id=external_event_id, include_review=True)
            record_status(db, room, reference, trigger["id"], external_event_id, receipt)

    def reviews(self, db, sdk, room, session, after, review_id, body):
        retry_cursor = None

        def lookup(trigger, event):
            nonlocal retry_cursor
            try:
                return sdk.get_event_status(trigger, external_event_id=event, include_review=True)
            except LamposError as exc:
                # Only an explicit temporary failure can be skipped on a
                # listing. A denied, missing or malformed receipt fails closed.
                if review_id or exc.status != 503:
                    raise
                if retry_cursor is None:
                    retry_cursor = after
                return None

        if review_id:
            rows = db.execute("""SELECT position,run,trigger_id,size,decision,id FROM review_batches
                                 WHERE room=? AND id=? AND position IS NOT NULL""", (room, review_id)).fetchall()
            if not rows:
                raise Problem(404, "review_not_found")
        else:
            pending = db.execute("""SELECT reference,trigger_id,event_id FROM review_events
                                    WHERE room=? AND run IS NULL AND checked IS NOT NULL
                                    ORDER BY checked,rowid LIMIT ?""", (room, REVIEW_PAGE)).fetchall()
            for reference, trigger, event in pending:
                receipt = lookup(trigger, event)
                if receipt is None:
                    with db:
                        db.execute("UPDATE review_events SET checked=? WHERE room=? AND reference=? AND run IS NULL",
                                   (time.time_ns(), room, reference))
                    continue
                record_status(db, room, reference, trigger, event, receipt)
            rows = db.execute("""SELECT position,run,trigger_id,size,decision,id FROM review_batches
                                 WHERE room=? AND position>? ORDER BY position LIMIT ?""",
                              (room, after, REVIEW_PAGE + 1)).fetchall()
        items = []
        for position, run, trigger, size, decision, local_id in rows[:REVIEW_PAGE]:
            links = db.execute("""SELECT reference,event_id FROM review_events
                                  WHERE room=? AND run=? AND trigger_id=? ORDER BY rowid""",
                               (room, run, trigger)).fetchall()
            require(len(links) == size)
            # Eligibility belongs to the whole run and can change. Never
            # reuse a previously observed OPEN after enrollment closes.
            live = lookup(trigger, links[0][1])
            if live is None:
                after = position
                continue
            require(live.get("run_id") == run and live.get("batch_size") == size
                    and DECISIONS.get(live["status"]) == decision
                    and live.get("review_state") in ("OPEN", "REVIEWED", "INELIGIBLE", "CLOSED"))
            state = live["review_state"]
            if review_id:
                # Only the Gateway knows whether this is an identical retry.
                if state not in ("OPEN", "REVIEWED"):
                    raise Problem(409, "review_unavailable")
                if body is None or "content_verdict" in body:
                    if decision != "publish":
                        raise Problem(409, "briefing_not_published")
                    message = published_message(db, sdk, room, session, run)
                    if body is None:
                        return message
                    if message["message_id"] != body["message_id"]:
                        raise Problem(404, "briefing_not_found")
                    sdk.review_briefing(run, expected_decision="publish", content_verdict=body["content_verdict"])
                else:
                    sdk.review_briefing(run, expected_decision=body["expected_decision"])
                return
            items.append(dict(id=local_id, references=[ref for ref, _ in links],
                              actual_decision=decision, review_state=state))
            after = position
        page = {"batches": items, "cursor": after, "more": len(rows) > REVIEW_PAGE}
        if retry_cursor is not None:
            page["retry_after_cursor"] = retry_cursor
        return page

    def handle(self, owner, sdk, slug, *, after=0, body=None, feedback_id=None, reviews=False, review_id=None):
        external, room = self.room_key(owner, slug)
        with self.locks[hash(room) % len(self.locks)], closing(sqlite3.connect(self.db)) as db:
            checkpoint = db.execute("SELECT session,source,visible,briefing_scan FROM checkpoints WHERE room=?",
                                    (room,)).fetchone()
            if reviews:
                if not checkpoint:
                    raise Problem(404, "room_not_found")
                self.authorize(sdk, owner, external, checkpoint[0])
                return self.reviews(db, sdk, room, checkpoint[0], after, review_id, body)
            if feedback_id:
                if not checkpoint:
                    raise Problem(404, "reply_not_found")
                return self.feedback(db, sdk, owner, external, room, checkpoint[0], feedback_id, body)
            if body is not None:
                return self.submit(db, sdk, owner, external, room, checkpoint, body)
            if not checkpoint:
                if after:
                    raise Problem(409, "invalid_cursor")
                return {"messages": [], "cursor": 0, "more": False}
            session, source, visible, scan = checkpoint
            head = self.authorize(sdk, owner, external, session)
            require(head >= source and (scan is None or 0 <= scan < source))
            if after > visible:
                raise Problem(409, "invalid_cursor")
            if (scan is not None or source < head) and visible - after < PAGE:
                source, visible, scan = self.pull(db, sdk, room, owner, checkpoint, head)
            rows = db.execute("SELECT position,id,role,body,reply_to,proactive FROM messages "
                              "WHERE room=? AND position>? ORDER BY position LIMIT ?", (room, after, PAGE))
            items = [dict(position=n, id=i, role=role, text=text, reply_to=reply, proactive=bool(proactive),
                          kind="briefing" if proactive else "reply" if reply else "message")
                     for n, i, role, text, reply, proactive in rows]
            cursor = items[-1]["position"] if items else after
            return {"messages": items, "cursor": cursor, "more": cursor < visible or source < head or scan is not None}

    def pull(self, db, sdk, room, owner, checkpoint, head):
        session, source, visible, scan = checkpoint
        # Recover only missed briefings up to the pre-upgrade watermark.
        # Later events are read normally on the next authorized request.
        start, end = (scan, source) if scan is not None else (source, head)
        limit = min(PAGE, end - start)
        events = sdk.get_session_events(session, after_seq=start, limit=limit)
        require(0 < len(events) <= limit)
        with db:
            for event in events:
                require(event["session_id"] == session and type(event["seq_no"]) is int
                        and event["seq_no"] == start + 1 and isinstance(event["id"], str) and event["id"]
                        and type(event.get("proactive", False)) is bool)
                start += 1
                if scan is not None and not event.get("proactive"):
                    continue
                message = self.project(db, room, owner, event)
                if message:
                    visible += 1
                    db.execute("INSERT INTO messages(room,position,id,event,role,body,reply_to,proactive) "
                               "VALUES (?,?,?,?,?,?,?,?)", (room, visible, *message))
            if scan is None:
                source = start
            else:
                scan = start if start < source else None
            db.execute("UPDATE checkpoints SET source=?,visible=?,briefing_scan=? WHERE room=?",
                       (source, visible, scan, room))
        return source, visible, scan

    def authorize(self, sdk, owner, external, session):
        info = sdk.get_session(session)
        viewer = info["viewer"]
        require(info["id"] == session and info["agent_id"] == self.agent and info["app_id"] == self.app_id
                and info.get("external_session_key") == external and info.get("topology") == "DIRECT"
                and info["status"] == "ACTIVE" and info["lineage_revision"] == 0
                and isinstance(viewer, dict) and viewer.get("app_id") == self.app_id
                and viewer.get("user_id") == viewer.get("actor_id") == owner and viewer.get("actor_type") == "HUMAN"
                and type(info["active_head_seq_no"]) is int)
        return info["active_head_seq_no"]

    def submit(self, db, sdk, owner, external, room, checkpoint, body):
        request, text = body["request_id"], body["text"]
        digest = hashlib.sha256(text.encode()).hexdigest()
        # Commit the business ID before the first network attempt. A crash
        # after remote acceptance must replay exactly this external ID.
        with db:
            db.execute("INSERT INTO requests VALUES (?,?,?,?,NULL) ON CONFLICT(room,request) DO NOTHING",
                       (room, request, digest, uuid.uuid4().hex))
            saved, message, event = db.execute("SELECT digest,message,event FROM requests "
                                               "WHERE room=? AND request=?", (room, request)).fetchone()
        if saved != digest:
            raise Problem(409, "request_id_reused")
        if checkpoint:
            self.authorize(sdk, owner, external, checkpoint[0])
        if not event:
            receipt = sdk.send_agent_message(self.agent, text, external_session_key=external,
                                             external_message_id=message, topology="DIRECT")
            session = receipt["session_id"]
            require(session and receipt["event_id"] and (not checkpoint or checkpoint[0] == session))
            if not checkpoint:
                self.authorize(sdk, owner, external, session)
            with db:
                if not checkpoint:
                    db.execute("INSERT INTO checkpoints(room,session) VALUES (?,?)", (room, session))
                db.execute("UPDATE requests SET event=? WHERE room=? AND request=?",
                           (receipt["event_id"], room, request))
                if receipt.get("run_id"):
                    db.execute("INSERT INTO run_links VALUES (?,?)", (message, receipt["run_id"]))
        return {"message_id": message}

    def feedback(self, db, sdk, owner, external, room, session, reply, body):
        # Resolve the displayed answer to its customer's committed request.
        # A run ID supplied by a client never participates in this lookup.
        self.authorize(sdk, owner, external, session)
        linked = db.execute("""
            SELECT question.id,link.run FROM messages answer
              JOIN messages question ON question.room=answer.room AND question.id=answer.reply_to
              JOIN requests r ON r.room=question.room AND r.message=question.id AND r.event=question.event
              LEFT JOIN run_links link ON link.message=r.message
             WHERE answer.room=? AND answer.id=? AND answer.role='assistant' AND question.role='user'
               AND answer.proactive=0 AND question.proactive=0
        """, (room, reply)).fetchone()
        if not linked:
            raise Problem(404, "reply_not_found")
        question, run_id = linked
        if not run_id:
            raise Problem(409, "missing_run_receipt")
        run = sdk.get_run(run_id)
        require(run["id"] == run_id and run["session_id"] == session
                and run.get("trigger_external_message_id") == question)
        if run["status"] != "COMPLETED":
            raise Problem(409, "run_not_completed")
        # The Gateway is the durable vote ledger, including ambiguous retries.
        if "reason" in body:
            sdk.negative_feedback(run_id, reason=body["reason"])
        else:
            sdk.negative_feedback(run_id)

    def project(self, db, room, owner, event):
        role = event["role"]
        actor, text = event.get("participant"), event.get("text")
        if event.get("proactive"):
            # A missing parent alone never makes a reply a briefing.
            require(role == "assistant" and event["modality"] == "TEXT"
                    and isinstance(actor, dict) and actor.get("actor_id") == self.agent
                    and actor.get("actor_type") == "AGENT" and "reply_to_external_message_id" not in actor
                    and event.get("external_message_id") == "lamp:event:" + event["id"]
                    and not any(event.get(k) for k in ("personal_pulse", "source_session_id", "run_id",
                                                       "tool", "call", "media", "reply_to_external_message_id"))
                    and isinstance(text, str) and text.strip())
            saved = db.execute("SELECT proactive,body FROM messages WHERE room=? AND event=?",
                               (room, event["id"])).fetchone()
            if saved:
                require(saved == (1, text))
                return None
            return (uuid.uuid4().hex, event["id"], role, text, None, 1)
        # Ordinary messages require an attributed request or a direct reply
        # to one. Never copy tool output, summaries or raw events.
        if event["modality"] != "TEXT" or role not in ("user", "assistant"):
            return None
        if not isinstance(actor, dict):
            return None
        user = role == "user"
        parent = event.get("external_message_id") if user else actor.get("reply_to_external_message_id")
        record = db.execute("SELECT event FROM requests WHERE room=? AND message=?", (room, parent)).fetchone()
        if not record:
            return None
        require(actor.get("actor_id") == (owner if user else self.agent)
                and actor.get("actor_type") == ("HUMAN" if user else "AGENT")
                and (not user or record[0] in (None, event["id"])))
        if not text:
            return None
        require(isinstance(text, str))
        return (parent if user else uuid.uuid4().hex, event["id"], role, text, None if user else parent, 0)


class Handler(BaseHTTPRequestHandler):
    timeout = 10

    def log_message(self, *args):
        pass  # No request data or authorization headers in access logs.

    def read_message(self, feedback=False, review=False):
        lengths = self.headers.get_all("Content-Length", [])
        if (self.headers.get_content_type() != "application/json" or "Transfer-Encoding" in self.headers
                or len(lengths) != 1 or not re.fullmatch(r"[0-9]{1,5}", lengths[0]) or int(lengths[0]) > 16384):
            raise Problem(400, "invalid_request")
        try:
            def unique_fields(fields):
                data = dict(fields)
                if len(data) != len(fields):
                    raise ValueError("Duplicate field")
                return data

            data = json.loads(self.rfile.read(int(lengths[0])).decode(), object_pairs_hook=unique_fields)
            if review:
                if (isinstance(data, dict) and set(data) == {"expected_decision"}
                        and data["expected_decision"] in ("publish", "suppress")):
                    return data
                if (isinstance(data, dict) and set(data) == {"expected_decision", "message_id", "content_verdict"}
                        and data["expected_decision"] == "publish"
                        and data["content_verdict"] in ("correct", "incorrect")
                        and isinstance(data["message_id"], str) and re.fullmatch("[a-f0-9]{32}", data["message_id"])):
                    return data
                raise Problem(400, "invalid_review")
            if feedback:
                if (isinstance(data, dict) and set(data) <= {"rating", "reason"} and data.get("rating") == "negative"
                        and ("reason" not in data or data["reason"] in FEEDBACK_REASONS)):
                    return data
                raise Problem(400, "invalid_feedback")
            if (isinstance(data, dict) and set(data) == {"request_id", "text"}
                    and isinstance(data["request_id"], str) and re.fullmatch(SLUG, data["request_id"])
                    and isinstance(data["text"], str) and data["text"].strip() and len(data["text"].encode()) <= 4096):
                return data
        except (ValueError, RecursionError):
            pass
        raise Problem(400, "invalid_message")

    def dispatch(self):
        try:
            inbox = self.server.inbox
            owner, sdk = inbox.authenticate(self.headers)
            url = urlsplit(self.path)
            messages = re.fullmatch(rf"/rooms/({SLUG})/messages(?:/([a-f0-9]{{32}})/feedback)?", url.path)
            reviews = re.fullmatch(rf"/rooms/({SLUG})/briefing-reviews(?:/([a-f0-9]{{32}}))?", url.path)
            match = messages or reviews
            post = self.command == "POST"
            if (not match or url.scheme or url.netloc or url.fragment or (messages and messages[2] and not post)
                    or (reviews and post and not reviews[2])):
                raise Problem(404, "not_found")
            if url.query and (post or match[2] or not re.fullmatch(r"after=[0-9]{1,18}", url.query)):
                raise Problem(400, "invalid_query")
            body = self.read_message(feedback=bool(messages and messages[2]), review=bool(reviews)) if post else None
            result = inbox.handle(owner, sdk, match[1], after=int(url.query[6:] or 0), body=body,
                                  feedback_id=messages and messages[2], reviews=bool(reviews), review_id=reviews and reviews[2])
            if match[2] and post:
                self.send_response(204)
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                return
            status = 202 if post else 200
        except Problem as exc:
            status, result = exc.status, {"error": exc.code}
        except LamposError as exc:
            if exc.status == 503:
                status, result = 503, {"error": "temporarily_unavailable"}
            else:
                status = 403 if exc.status in (401, 403, 404) else 409 if exc.status == 409 else 502
                result = {"error": "agent_request_rejected"}
        except (OSError, HTTPException, ValueError, TypeError, KeyError, sqlite3.Error):
            status, result = 503, {"error": "temporarily_unavailable"}
        payload = json.dumps(result).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    do_GET = do_POST = dispatch


def serve(inbox: Inbox, port=0):
    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    server.inbox = inbox
    return server


if __name__ == "__main__":
    try:
        accounts = {"alice": os.environ["DESK_ALICE_TOKEN"]}
        if os.getenv("DESK_BOB_TOKEN"):
            accounts["bob"] = os.environ["DESK_BOB_TOKEN"]
        inbox = Inbox(Path.home() / ".lamp-business-demo" / "inbox.sqlite3",
                      os.getenv("LAMP_GATEWAY", "http://127.0.0.1:8080"), os.environ["LAMP_APP_ID"],
                      os.getenv("LAMP_AGENT_ID", "lumi"), os.environ["LAMP_APP_KEY"], accounts)
        with serve(inbox, int(os.getenv("DESK_PORT", "8787"))) as server:
            print(f"Customer inbox listening on http://127.0.0.1:{server.server_port}", flush=True)
            server.serve_forever()
    except KeyboardInterrupt:
        pass
    except (KeyError, OSError, ValueError, sqlite3.Error):
        raise SystemExit("Check application settings, demo tokens, database directory and port. See README.md.") from None
