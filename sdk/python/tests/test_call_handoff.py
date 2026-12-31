import hashlib
import json
import os
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit
from urllib.request import Request, urlopen

from lampos_sdk import LamposClient, LamposError

CASE = json.loads((Path(__file__).resolve().parents[2] / "contracts.json").read_text(encoding="utf8"))["callTask"]
SPEC = CASE["preview"]
REVIEW = {**SPEC, **CASE["review"]}
ADMITTED = {**REVIEW, **CASE["admitted"]}
FINISHED = {**ADMITTED, **CASE["completed"]}
HASH = REVIEW["action_hash"]
LIVE = os.environ.get("LAMP_SDK_GATEWAY")
PREFIX = "/v1/agent-api"


class Fixture(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_GET(self):
        raw = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        self.server.requests.append((self.command, self.path, self.headers.get("Authorization"), json.loads(raw) if raw else None))
        reply = self.server.reply
        if callable(reply):
            reply = reply()
        code, headers, body = reply.pop(0) if isinstance(reply, list) else reply
        self.send_response(code)
        for key, value in headers.items():
            self.send_header(key, value)
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            # The client can reject an invalid download as soon as its headers arrive.
            pass

    do_POST = do_GET


class HandoffTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), Fixture)
        worker = threading.Thread(target=cls.server.serve_forever, daemon=True)
        worker.start()
        cls.addClassCleanup(worker.join)
        cls.addClassCleanup(cls.server.server_close)
        cls.addClassCleanup(cls.server.shutdown)

    def setUp(self):
        self.server.requests = []
        self.client = LamposClient(f"http://127.0.0.1:{self.server.server_port}", access_token="fixture", timeout=3)

    def reply(self, status, row):
        self.server.reply = status, {"Content-Type": "application/json"}, json.dumps(row).encode()

    def test_two_explicit_requests_and_a_bound_result(self):
        self.reply(200, REVIEW)
        reviewed = self.client.preview_call_handoff(SPEC)
        self.assertEqual(reviewed, REVIEW)
        self.assertEqual(self.server.requests, [
            ("POST", PREFIX + "/call-handoffs/preview", "Bearer fixture", SPEC)])
        self.reply(202, ADMITTED)
        admitted = self.client.confirm_call_handoff(reviewed, expected_action_hash=HASH)
        self.assertEqual(admitted, ADMITTED)
        self.assertEqual(self.server.requests[-1], ("POST", PREFIX + "/call-handoffs/confirm", "Bearer fixture",
                                                   {**SPEC, "expected_action_hash": HASH}))
        self.reply(200, FINISHED)
        self.assertEqual(self.client.get_call_handoff(admitted["run_id"], expected_action_hash=HASH), FINISHED)
        self.assertEqual(self.server.requests[-1], ("GET", PREFIX + "/runs/" + admitted["run_id"] + "/call-handoff",
                                                   "Bearer fixture", None))

    def test_reject_overrides_and_wrong_evidence(self):
        for change in ({"call_id": "other"}, {"actor_id": "other"}, {"expected_action_hash": HASH},
                       {"source_seq_no": True}, {"text": "月" * 3000}, {"edge_read": None},
                       {"edge_read": {**SPEC["edge_read"], "path": "../other.csv"}},
                       {"edge_read": {**SPEC["edge_read"], "write": True}}):
            with self.assertRaises(ValueError):
                self.client.preview_call_handoff({**SPEC, **change})
        with self.assertRaises(ValueError):
            self.client.confirm_call_handoff(REVIEW, expected_action_hash="0" * 64)
        with self.assertRaises(ValueError):
            self.client.confirm_call_handoff(ADMITTED, expected_action_hash=HASH)
        self.assertFalse(self.server.requests)
        for change in ({"session_id": ADMITTED["run_id"]}, {"source_seq_no": 1}, {"text": "different"},
                       {"edge_read": {**SPEC["edge_read"], "path": "elsewhere.csv"}}):
            self.reply(200, {**REVIEW, **change})
            with self.assertRaises(LamposError):
                self.client.preview_call_handoff(SPEC)
        for change in ({"action_hash": "0" * 64}, {"agent_version": 8}, {"turn_id": "other"},
                       {"source_transcript": "Not reviewed"}, {"result_seq_no": 2}):
            self.reply(202, {**ADMITTED, **change})
            with self.assertRaises(LamposError):
                self.client.confirm_call_handoff(REVIEW, expected_action_hash=HASH)
        for change in ({"run_id": SPEC["session_id"]}, {"result_event_id": None}, {"result_seq_no": 0},
                       {"action_hash": "0" * 64}, {"status": "FAILED"}):
            self.reply(200, {**FINISHED, **change})
            with self.assertRaises(LamposError) as failure:
                self.client.get_call_handoff(ADMITTED["run_id"], expected_action_hash=HASH)
            self.assertEqual((failure.exception.status, failure.exception.code), (502, "invalid_response"))
        self.reply(409, {"code": "conflict"})
        with self.assertRaises(LamposError) as failure:
            self.client.confirm_call_handoff(REVIEW, expected_action_hash=HASH)
        self.assertEqual((failure.exception.status, failure.exception.code), (409, "conflict"))

    def test_private_download_and_call_scope(self):
        data = b"a,b\n" * 65537
        digest = hashlib.sha256(data).hexdigest()
        item, sid = CASE["artifact_id"], SPEC["session_id"]
        headers = {"Content-Length": str(len(data)), "Content-Type": "text/csv",
                   "Content-Disposition": "attachment; filename=LampOS-" + item + ".csv",
                   "X-Lamp-Artifact-SHA256": digest}
        self.server.reply = 200, headers, data
        verified = self.client.download_artifact(sid, item, expected_sha256=digest, expected_size=len(data))
        self.assertEqual((verified.sha256, verified.data), (digest, data))
        self.assertEqual(self.server.requests[-1], ("GET", PREFIX + f"/sessions/{sid}/artifacts/{item}/download",
                                                   "Bearer fixture", None))
        def switch_account():
            self.reply(200, {"access_token": "next", "refresh_token": "updated", "token_type": "Bearer", "expires_in": 60})
            self.client.login_passwordless(handle="next-owner")
            return 200, headers, data

        self.server.reply = switch_account
        with self.assertRaises(LamposError) as switched:
            self.client.download_artifact(sid, item)
        self.assertEqual(switched.exception.status, 401)
        for change in ({"Content-Length": str(129 << 20)}, {"Content-Length": str(len(data) + 1)},
                       {"Content-Type": "text/html"}, {"Content-Disposition": "attachment; filename=elsewhere.csv"},
                       {"X-Lamp-Artifact-SHA256": "0" * 64}, {"Content-Encoding": "gzip"}, {"Content-Range": "bytes 0-1/*"}):
            self.server.reply = 200, {**headers, **change}, data
            with self.assertRaises(LamposError):
                self.client.download_artifact(sid, item)
        self.server.reply = 200, headers, data
        with self.assertRaises(LamposError):
            self.client.download_artifact(sid, item, expected_sha256="0" * 64)
        for wrong in ("https://other.invalid/file", item + "?actor=bob"):
            with self.assertRaises(ValueError):
                self.client.download_artifact(sid, wrong)
        media = CASE["attachment"]
        event = {"session_id": sid, "seq_no": 9, "call": {"call_id": REVIEW["call_id"], "turn_id": "a+b"},
                 "modality": "AUDIO_CALL", "role": "user", "media": [media]}
        self.server.reply = 200, {**headers, "Content-Type": "audio/wav",
                                 "Content-Disposition": "attachment; filename=LampOS-" + media["uri"].removeprefix("artifact://") + ".wav"}, data
        self.assertEqual(self.client.download_call_media(event, media["uri"]).data, data)
        path = urlsplit(self.server.requests[-1][1])
        self.assertEqual(path.path, "/v1/realtime/calls/" + REVIEW["call_id"] + "/media")
        self.assertEqual(parse_qs(path.query), {"session_id": [sid], "turn_id": ["a+b"], "role": ["user"],
                                               "uri": [media["uri"]], "event_seq": ["9"]})
        with self.assertRaises(ValueError):
            self.client.download_call_media(event, "artifact://" + item)
        with self.assertRaises(ValueError):
            self.client.download_call_media(event, media["uri"], max_bytes=(6 << 20) + 1)

    def test_redirect_cannot_forward_the_owner(self):
        # A different host naming the same fixture makes an unexpected follow visible.
        self.server.reply = 307, {"Location": f"http://localhost:{self.server.server_port}/other"}, b""
        with self.assertRaises(LamposError):
            self.client.download_artifact(SPEC["session_id"], CASE["artifact_id"])
        self.assertEqual(len(self.server.requests), 1)

    def test_refresh_retries_only_the_reviewed_request(self):
        client = LamposClient(self.client.base_url, access_token="first", refresh_token="fixture")
        rotated = {"access_token": "second", "refresh_token": "updated", "token_type": "Bearer", "expires_in": 60}
        self.server.reply = [(401, {}, b"{}"), (200, {}, json.dumps(rotated).encode()),
                             (202, {}, json.dumps(ADMITTED).encode())]
        self.assertEqual(client.confirm_call_handoff(REVIEW, expected_action_hash=HASH), ADMITTED)
        first, renewal, retry = self.server.requests
        self.assertEqual(renewal[1], "/v1/auth/refresh")
        self.assertEqual((first[2], retry[2]), ("Bearer first", "Bearer second"))
        self.assertEqual((first[1], first[3]), (retry[1], retry[3]))


@unittest.skipUnless(LIVE and os.environ.get("LAMP_SDK_CALL_FIXTURE"), "requires a saved loopback call")
class CallGatewayTests(unittest.TestCase):
    def test_saved_turn_to_confirmed_result_and_download(self):
        owner, other = LamposClient(LIVE, timeout=10), LamposClient(LIVE, timeout=10)
        owner.login_passwordless(handle="handoff-python")
        other.login_passwordless(handle="other-python")
        sid = owner.me()["primary_session"]["id"]
        event = next(e for e in owner.get_session_events(sid) if e["role"] == "user" and e.get("call"))
        uri = next(m["uri"] for m in event["media"] if m["mime"] == "audio/wav")
        self.assertTrue(owner.download_call_media(event, uri).data.startswith(b"RIFF"))
        with self.assertRaises(LamposError) as denied:
            other.download_call_media(event, uri)
        self.assertEqual(denied.exception.status, 404)
        spec = {"source_session_id": sid, "source_event_id": event["id"], "source_seq_no": event["seq_no"],
                "session_id": sid, "text": "Prepare my next task."}
        review = owner.preview_call_handoff(spec)
        self.assertEqual(review["source_transcript"], event["text"])
        approved = review["action_hash"]
        receipt = owner.confirm_call_handoff(review, expected_action_hash=approved)
        self.assertEqual(owner.confirm_call_handoff(review, expected_action_hash=approved)["run_id"], receipt["run_id"])
        for _ in range(100):
            final = owner.get_call_handoff(receipt["run_id"], expected_action_hash=approved)
            if final["status"] == "COMPLETED":
                break
            time.sleep(0.05)
        self.assertEqual(final["status"], "COMPLETED")
        last = owner.get_session_events(sid)[-1]
        self.assertEqual((final["result_event_id"], final["result_seq_no"]), (last["id"], last["seq_no"]))
        with self.assertRaises(LamposError) as denied:
            other.get_call_handoff(final["run_id"])
        self.assertEqual(denied.exception.status, 404)
        data = b"date,total\n" + b"August,12\n" * 55000
        req = Request(LIVE + PREFIX + f"/sessions/{sid}/artifacts", data=data,
                      headers={"Content-Type": "text/csv", "Authorization": "Bearer " + owner.access_token})
        with urlopen(req, timeout=10) as response:
            item = json.load(response)
        file = owner.download_artifact(sid, item["artifact_id"], expected_size=item["size_bytes"],
                                       expected_sha256=item["sha256"])
        self.assertEqual(file.data, data)
        with self.assertRaises(LamposError) as denied:
            other.download_artifact(sid, item["artifact_id"])
        self.assertEqual(denied.exception.status, 404)
