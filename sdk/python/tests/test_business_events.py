import io
import json
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError

from lampos_sdk import LamposBusinessClient, LamposError

CASES = json.loads((Path(__file__).resolve().parents[2] / "contracts.json").read_text(encoding="utf8"))
ROW = CASES["eventTrigger"]
KEY = "fixture-key-" * 3
OPTIONS = {"session_id": ROW["session_id"], "instruction": ROW["instruction"], "operation_id": ROW["operation_id"]}


def response(status, value=None):
    res = io.BytesIO(json.dumps(value).encode() if value is not None else b"")
    res.status = status
    return res


class BusinessEventsTests(unittest.TestCase):
    def setUp(self):
        self.actor = LamposBusinessClient("https://example.test", app_key=KEY, user_id="customer", actor_id="viewer")

    def test_unsigned_delivery_uses_bound_actor_and_stable_bytes(self):
        cases = list(CASES["businessEvents"])
        replies = dict(CASES, eventPage=[ROW])
        sent = []

        def submit(request, timeout):
            case = cases.pop(0)
            path = case["path"].format(trigger_id=ROW["id"]) + case.get("query", "")
            self.assertEqual(request.full_url, "https://example.test/v1/agent-api" + path)
            self.assertEqual(request.get_method(), case.get("method", "POST"))
            headers = {k.lower(): v for k, v in request.header_items()}
            self.assertEqual(headers["x-lamp-app-key"], KEY)
            self.assertEqual(headers["x-lamp-user-id"], "customer")
            self.assertEqual(headers["x-lamp-actor-id"], "viewer")
            self.assertEqual(headers["x-lamp-actor-type"], "HUMAN")
            self.assertEqual(headers.get("if-match"), case.get("if_match"))
            self.assertNotIn("x-lamp-signature-256", headers)
            self.assertNotIn("authorization", headers)
            self.assertEqual(json.loads(request.data) if request.data else None, case.get("body"))
            if path.endswith("/events"):
                sent.append(request.data)
            return response(case["status"], replies.get(case.get("response")))

        with patch("urllib.request.OpenerDirector.open", side_effect=submit) as submit_request:
            actor = self.actor
            row = actor.create_event_trigger("order-desk", **OPTIONS, coalesce_window_ms=30000, max_batch_size=2)
            self.assertEqual(row, ROW)
            self.assertEqual(actor.get_event_trigger(row["id"]), row)
            self.assertEqual(actor.list_event_triggers("order-desk", session_id=row["session_id"],
                                                       after=CASES["key"], limit=10), [row])
            payload = {"order": "48", "notes": ["延迟", None, False]}
            for data, duplicate in ((payload, False), (dict(reversed(payload.items())), True)):
                receipt = actor.push_event(row["id"], data, external_event_id="shipment-48-3", trigger_revision=1)
                self.assertEqual(receipt, {"external_event_id": "shipment-48-3", "duplicate": duplicate})
            actor.cancel_event_trigger(row["id"], revision=1)
        self.assertEqual(submit_request.call_count, len(CASES["businessEvents"]))
        self.assertEqual(sent[0], sent[1])
        self.assertEqual(sent[0], json.dumps(CASES["businessEvents"][3]["body"], ensure_ascii=False,
                                             separators=(",", ":"), sort_keys=True).encode())

    def test_invalid_input_stays_local(self):
        actor = self.actor
        with patch("urllib.request.OpenerDirector.open") as send:
            for change in ({"session_id": ".."}, {"operation_id": ""}, {"operation_id": "界" * 86},
                           {"instruction": " "}, {"instruction": "界" * 2731}, {"max_batch_size": 33},
                           {"max_batch_size": 0}, {"coalesce_window_ms": 86400001},
                           {"coalesce_window_ms": True}, {"snapshot": {}}, {"hmac_secret_ref": "test"}):
                with self.assertRaises((TypeError, ValueError)):
                    actor.create_event_trigger("order-desk", **{**OPTIONS, **change})
            for payload in (None, [], {"value": float("nan")}, {1: "key"}, {"value": (1, 2)},
                            {"value": "界" * 22000}, {"value": "bad\0value"}):
                with self.assertRaises(ValueError):
                    actor.push_event(ROW["id"], payload, external_event_id="shipment-48-3", trigger_revision=1)
            for revision in (True, None, 0, -1, 2**63):
                with self.assertRaises(ValueError):
                    actor.cancel_event_trigger(ROW["id"], revision=revision)
                with self.assertRaises(ValueError):
                    actor.push_event(ROW["id"], {}, external_event_id="event", trigger_revision=revision)
            with self.assertRaises(TypeError):
                actor.push_event(ROW["id"], {}, external_event_id="event")
            with self.assertRaises(TypeError):
                actor.push_event(ROW["id"], {}, external_event_id="event", trigger_revision=1, adapter="custom")
            with self.assertRaises(ValueError):
                actor.list_event_triggers("order-desk", session_id=ROW["session_id"], limit=201)
            send.assert_not_called()

    def test_refuse_misbound_or_signed_responses(self):
        rows = [{"kind": "CRON"}, {"id": CASES["key"]}, {"signed_events": True}, {"revision": False},
                {"snapshot": {}}, {"hmac_secret_ref": "ref"}]
        for change in rows:
            with (patch("urllib.request.OpenerDirector.open", return_value=response(200, {**ROW, **change})) as send,
                  self.assertRaises(LamposError) as invalid):
                self.actor.cancel_event_trigger(ROW["id"], revision=1)
            self.assertEqual(invalid.exception.status, 502)
            self.assertEqual(send.call_count, 1)
        for change in ({"agent_id": "other"}, {"session_id": CASES["key"]}, {"operation_id": "different"}):
            with (patch("urllib.request.OpenerDirector.open", return_value=response(201, {**ROW, **change})),
                  self.assertRaises(LamposError)):
                self.actor.create_event_trigger("order-desk", **OPTIONS)
        with (patch("urllib.request.OpenerDirector.open", return_value=response(202, CASES["eventReceipt"])),
              self.assertRaises(LamposError)):
            self.actor.push_event(ROW["id"], {}, external_event_id="different", trigger_revision=1)

    def test_stale_cancel_does_not_silently_use_the_new_revision(self):
        actor = LamposBusinessClient("https://example.test", access_token="fixture")
        error = HTTPError("https://example.test", 412, "precondition", {}, io.BytesIO(b'{"code":"trigger_revision_changed"}'))
        with (patch("urllib.request.OpenerDirector.open", side_effect=[response(200, {**ROW, "revision": 2}), error]) as send,
              self.assertRaises(LamposError) as stale):
            actor.cancel_event_trigger(ROW["id"], revision=1)
        self.assertEqual(stale.exception.status, 412)
        request = send.call_args.args[0]
        self.assertEqual(request.get_header("If-match"), '"1"')
        self.assertEqual(request.get_header("Authorization"), "Bearer fixture")
        self.assertFalse(request.has_header("X-lamp-app-key"))
