import base64
import hashlib
import hmac
import json
import os
import runpy
import sqlite3
import time
import unittest
from pathlib import Path
from urllib.request import urlopen

from lampos_sdk import LamposBusinessClient, LamposError, verify_business_webhook


class BusinessTests(unittest.TestCase):
    def test_identity_and_webhook_binding(self):
        key = "sdk-local-fixture-" * 3
        with self.assertRaises(ValueError):
            LamposBusinessClient("https://example.test", app_key=key, user_id="user", access_token="user")
        with self.assertRaises(ValueError):
            LamposBusinessClient("http://example.test", app_key=key, user_id="user")
        app = LamposBusinessClient("https://example.test", app_key=key, user_id="user")
        with self.assertRaises(ValueError):
            app.send_message("session", "hi", external_message_id="lamp:event:reserved")
        with self.assertRaises(ValueError):
            app.send_message("session", "hi", external_message_id="界" * 86)
        data = {"event_id": "delivery", "app_id": "shop", "agent_id": "demo", "session_id": "room",
                "external_session_key": "owner:chat", "trigger_external_message_id": "msg", "run_id": "run",
                "event_type": "run.completed", "created_at": "2026-01-01T00:00:00Z", "payload": {"status": "COMPLETED"}}
        raw = json.dumps(data).encode()
        signature = "sha256=" + hmac.new(key.encode(), raw, hashlib.sha256).hexdigest()
        opts = {"event_id": "delivery", "app_id": "shop", "secret": key, "signature": signature}
        self.assertEqual(verify_business_webhook(raw, **opts), data)
        for mutation in ({"event_id": "other"}, {"app_id": "other"}, {"signature": signature + "0"}):
            with self.assertRaises(ValueError):
                verify_business_webhook(raw, **{**opts, **mutation})
        with self.assertRaises(ValueError):
            verify_business_webhook(raw + b" ", **opts)

    @unittest.skipUnless(os.getenv("SDK_RECEIVER") and os.getenv("LAMP_SDK_GATEWAY"), "requires the SDK test server")
    def test_business_gateway_and_signed_delivery(self):
        url = os.environ["LAMP_SDK_GATEWAY"]
        opts = {"app_key": os.environ["SDK_APP_KEY"], "user_id": "account-py", "actor_id": "alice", "display_name": "Alice"}
        app = LamposBusinessClient(url, **opts)
        room = "account-py:room-1"
        message = {"external_session_key": room, "external_message_id": "message-1", "topology": "GROUP",
                   "delivery_mode": "INGEST_ONLY"}
        first = app.send_agent_message("dot-default", "Background context", **message)
        self.assertEqual(first["delivery_mode"], "INGEST_ONLY")
        self.assertNotIn("run_id", first)
        with self.assertRaises(ValueError):
            app.stream_run(first)
        with self.assertRaises(LamposError) as conflict:
            app.send_agent_message("dot-default", "Changed body", **message)
        self.assertEqual(conflict.exception.status, 409)
        with self.assertRaises(LamposError) as unauthorized:
            LamposBusinessClient(url, **{**opts, "actor_id": "bob"}).get_session(first["session_id"])
        self.assertEqual(unauthorized.exception.status, 403)
        bearer = LamposBusinessClient(url, access_token=app.exchange_token()["access_token"],
                                       actor_id="alice", display_name="Alice")
        info = bearer.get_session(first["session_id"])
        self.assertEqual((info["app_id"], info["external_session_key"], info["viewer"]["actor_id"]), ("sdk-shop", room, "alice"))
        receipt = bearer.send_message(info["id"], "What changed?", external_message_id="message-2")
        duplicate = app.send_message(info["id"], "What changed?", external_message_id="message-2")
        self.assertEqual(duplicate, {**receipt, "duplicate": True})
        stream = list(app.stream_run(receipt))
        self.assertEqual(stream[-1].event, "agent.run.completed")
        self.assertEqual(stream[-1].data["text"], "Done")
        self.assertEqual(bearer.get_run(receipt["run_id"])["status"], "COMPLETED")
        history = app.get_session_events(info["id"], after_seq=first["seq_no"])
        self.assertEqual(history[0]["id"], receipt["event_id"])
        self.assertEqual(history[-1]["id"], stream[-1].data["event_id"])
        app.negative_feedback(receipt["run_id"])
        app.negative_feedback(receipt["run_id"])
        deadline = time.monotonic() + 12
        while True:
            with urlopen(os.environ["SDK_RECEIVER"] + "/" + receipt["run_id"], timeout=3) as r:
                deliveries = json.load(r)
            if len(deliveries) >= 2 or time.monotonic() > deadline:
                break
            time.sleep(.1)
        self.assertGreaterEqual(len(deliveries), 2)
        self.assertEqual(deliveries[0], deliveries[1])
        delivery = deliveries[1]
        event = verify_business_webhook(base64.b64decode(delivery["body"]), app_id="sdk-shop",
                                        event_id=delivery["event_id"], signature=delivery["signature"],
                                        secret=os.environ["SDK_WEBHOOK_KEY"])
        self.assertEqual((event["run_id"], event["event_type"], event["trigger_external_message_id"],
                          event["payload"]["text"]), (receipt["run_id"], "run.completed", "message-2", "Done"))
        sample = Path(__file__).resolve().parents[3] / "examples/business-sdk/receiver.py"
        accept = runpy.run_path(str(sample))["accept"]
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        for index, row in enumerate(deliveries):
            self.assertEqual(accept(db, base64.b64decode(row["body"]), signature=row["signature"], app_id="sdk-shop",
                                    event_id=row["event_id"], secret=os.environ["SDK_WEBHOOK_KEY"]), index == 0)
        self.assertEqual(db.execute("SELECT count(*) FROM inbox").fetchone()[0], 1)
