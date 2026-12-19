from __future__ import annotations

import http.server
import json
import threading
import unittest
from urllib.parse import parse_qs, urlsplit

from lampos_sdk import LamposBusinessClient, LamposError

APP_KEY = "paas-sdk-test-key-" * 3
SESSION_ID = "11111111-1111-4111-8111-111111111111"
RUN_ID = "22222222-2222-4222-8222-222222222222"
CANVAS_ID = "33333333-3333-4333-8333-333333333333"
MEMORY_ID = "44444444-4444-4444-8444-444444444444"
CALL_ID = "55555555-5555-4555-8555-555555555555"
LEASE_ID = "lease-1"
TRIGGER_ID = "66666666-6666-4666-8666-666666666666"
PNG_BYTES = b"\x89PNG\r\n\x1a\nfake-png"
PDF_BYTES = b"%PDF-1.4\nhello"


class _RecordedServer:
    def __init__(self) -> None:
        self.requests: list[dict[str, object]] = []
        self.access_url_override: str | None = None
        self.redirect_content = False
        outer = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:
                return

            def _handle(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length) if length else b""
                parsed = urlsplit(self.path)
                outer.requests.append({
                    "method": self.command,
                    "path": parsed.path,
                    "query": parse_qs(parsed.query),
                    "headers": {k.lower(): v for k, v in self.headers.items()},
                    "raw": raw,
                })
                path = parsed.path

                if path == "/v1/agent-api/attachments" and self.command == "POST":
                    return self._json(201, {"attachment_id": "att-1", "media_type": "image/png"})
                if path == f"/v1/agent-api/sessions/{SESSION_ID}/artifacts" and self.command == "POST":
                    return self._json(201, {
                        "artifact_id": "art:1", "artifact_uri": "artifact://art:1",
                        "mime_type": "application/pdf", "size_bytes": len(raw),
                        "line_count": 2, "sha256": "a" * 64,
                    })
                if path == f"/v1/agent-api/sessions/{SESSION_ID}/artifacts/art:1" and self.command == "GET":
                    return self._json(200, {
                        "artifact_id": "art:1", "artifact_uri": "artifact://art:1",
                        "mime_type": "application/pdf", "size_bytes": len(PDF_BYTES),
                        "line_count": 2, "sha256": "a" * 64,
                    })
                if path == f"/v1/agent-api/sessions/{SESSION_ID}/artifacts/art:1/access" and self.command == "GET":
                    url = outer.access_url_override or f"/v1/agent-api/sessions/{SESSION_ID}/artifacts/art:1/content?ticket=tok"
                    return self._json(200, {"url": url, "expires_at": "2026-12-31T00:00:00Z"})
                if path == f"/v1/agent-api/sessions/{SESSION_ID}/artifacts/art:1/content" and self.command == "GET":
                    if outer.redirect_content:
                        self.send_response(302)
                        self.send_header("Location", "https://attacker.example/evil")
                        self.end_headers()
                        return
                    self.send_response(200)
                    self.send_header("Content-Type", "application/pdf")
                    self.send_header("Content-Length", str(len(PDF_BYTES)))
                    self.end_headers()
                    self.wfile.write(PDF_BYTES)
                    return
                if path.endswith("/messages") and self.command == "POST":
                    return self._json(202, {
                        "session_id": SESSION_ID, "run_id": RUN_ID, "event_id": "ev-1",
                        "seq_no": 1, "delivery_mode": "TRIGGER_RUN", "duplicate": False,
                        "stream_url": f"/v1/agent-api/sessions/{SESSION_ID}/stream",
                    })
                if path == f"/v1/agent-api/canvases/{CANVAS_ID}" and self.command in ("GET", "PUT"):
                    rev = 2 if self.command == "PUT" else int(parse_qs(parsed.query).get("revision", ["1"])[0])
                    return self._json(200, {
                        "canvas_id": CANVAS_ID, "session_id": SESSION_ID, "agent_id": "assistant-one",
                        "title": "Plan", "kind": "markdown", "language": "md", "content": "# Hello",
                        "current_revision": rev, "updated_by": "USER",
                        "created_at": "2026-01-01T00:00:00Z", "updated_at": "2026-01-01T00:00:00Z",
                    })
                if path == f"/v1/agent-api/canvases/{CANVAS_ID}/revisions" and self.command == "GET":
                    return self._json(200, {
                        "revisions": [{
                            "revision": 2, "author_type": "USER", "author_id": "u1",
                            "patch_summary": "edit", "hunks": [], "created_at": "2026-01-01T00:00:00Z",
                        }],
                        "next_before": 2,
                    })
                if path == "/v1/agent-api/memory/core" and self.command in ("GET", "PUT"):
                    return self._json(200, {
                        "scope": "AGENT_SCOPED", "agent_id": "assistant-one", "content": "notes",
                        "version": 3, "token_count": 10, "max_tokens": 4096,
                        "core_slots": {
                            "identity": "id", "preferences": "pref", "active_projects": "proj",
                            "communication_style": "concise", "constraints": "none",
                        },
                    })
                if path == "/v1/agent-api/memory/items" and self.command == "GET":
                    return self._json(200, {"items": [], "evidence_time_available": True})
                if path == "/v1/agent-api/memory/items" and self.command == "POST":
                    payload = json.loads(raw)
                    return self._json(201, {
                        "id": MEMORY_ID, "scope": payload["scope"],
                        "agent_id": payload.get("agent_id", ""), "kind": "SEMANTIC",
                        "fact": payload["fact"], "salience": payload["salience"],
                        "valid_from": "2026-01-01T00:00:00Z", "ingested_at": "2026-01-01T00:00:00Z",
                    })
                if path == f"/v1/agent-api/memory/items/{MEMORY_ID}" and self.command == "DELETE":
                    self.send_response(204)
                    self.end_headers()
                    return
                if path == f"/v1/agent-api/memory/{MEMORY_ID}/evidence" and self.command == "GET":
                    return self._json(200, {"items": []})
                if path == "/v1/agent-api/triggers" and self.command == "POST":
                    payload = json.loads(raw)
                    return self._json(201, {
                        "id": TRIGGER_ID, "session_id": payload["session_id"], "agent_id": payload["agent_id"],
                        "operation_id": payload["operation_id"], "instruction": payload["instruction"],
                        "kind": "EVENT_STREAM", "signed_events": False, "revision": 1, "status": "ACTIVE",
                        "created_at": "2026-01-01T00:00:00Z", "updated_at": "2026-01-01T00:00:00Z",
                    })
                if path == f"/v1/agent-api/sessions/{SESSION_ID}/calls" and self.command == "POST":
                    return self._json(201, {
                        "call_id": CALL_ID, "token": "call-tok", "signaling_url": "wss://example.test/ws",
                        "expires_at": "2026-12-31T00:00:00Z", "transport": "websocket", "sync_call_context": True,
                    })
                if path == f"/v1/agent-api/sessions/{SESSION_ID}/calls/{CALL_ID}" and self.command == "DELETE":
                    self.send_response(204)
                    self.end_headers()
                    return
                if path == f"/v1/agent-api/sessions/{SESSION_ID}/plan" and self.command == "GET":
                    return self._json(200, {
                        "session_id": SESSION_ID, "run_id": RUN_ID,
                        "plan": {"session_id": SESSION_ID, "run_id": RUN_ID, "revision": 1, "goal": "ship", "items": []},
                    })
                if path == f"/v1/agent-api/sessions/{SESSION_ID}/steer" and self.command == "POST":
                    payload = json.loads(raw)
                    return self._json(202, {
                        "id": "st-1", "session_id": SESSION_ID, "run_id": RUN_ID,
                        "text": payload["text"], "status": "PENDING",
                    })
                if path == f"/v1/agent-api/sessions/{SESSION_ID}/queue" and self.command == "GET":
                    return self._json(200, [{
                        "id": "q-1", "session_id": SESSION_ID, "position": 1,
                        "text": "next", "status": "QUEUED", "attachment_count": 0,
                    }])
                if path == f"/v1/agent-api/runs/{RUN_ID}/hitl" and self.command == "POST":
                    return self._json(200, {
                        "id": RUN_ID, "dot_id": "d1", "session_id": SESSION_ID, "status": "RUNNING",
                        "checkpoint_step": 1, "lease_epoch": 1,
                        "created_at": "2026-01-01T00:00:00Z", "updated_at": "2026-01-01T00:00:00Z",
                    })
                if path == f"/v1/agent-api/sessions/{SESSION_ID}/runs/{RUN_ID}/previews/42/open" and self.command == "POST":
                    return self._json(200, {"url": "https://preview.example/p/42", "expires_at": "2026-12-31T00:00:00Z"})
                if path == f"/v1/agent-api/sessions/{SESSION_ID}/computer" and self.command == "GET":
                    return self._json(200, {"id": "sb-1", "state": "running", "active_lease_count": 1})
                if path.startswith(f"/v1/agent-api/sessions/{SESSION_ID}/computer/") and self.command == "POST":
                    action = path.rsplit("/", 1)[-1]
                    if action in ("view", "takeover"):
                        return self._json(200, {
                            "url": f"/v1/me/computer/stream/{LEASE_ID}", "lease_id": LEASE_ID,
                            "expires_at": "2026-12-31T00:00:00Z", "ticket_expires_at": "2026-12-31T00:00:00Z",
                            "ticket": "dt-1", "subprotocols": ["binary", "lamp-dt-1"],
                        })
                    return self._json(200, {"id": "sb-1", "state": action})
                if path == f"/v1/agent-api/sessions/{SESSION_ID}/computer/leases/{LEASE_ID}" and self.command == "DELETE":
                    self.send_response(204)
                    self.end_headers()
                    return
                return self._json(404, {"error": "not found"})

            def _json(self, code: int, payload: object) -> None:
                data = json.dumps(payload).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            do_GET = _handle
            do_POST = _handle
            do_PUT = _handle
            do_DELETE = _handle

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.base_url = f"http://127.0.0.1:{self.server.server_port}"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)


class BusinessPaasTests(unittest.TestCase):
    def setUp(self) -> None:
        self.srv = _RecordedServer()
        self.addCleanup(self.srv.close)
        self.client = LamposBusinessClient(
            self.srv.base_url, app_key=APP_KEY, user_id="user-42", actor_id="user-42",
        )

    def _assert_auth(self, req: dict[str, object]) -> None:
        headers = req["headers"]
        assert isinstance(headers, dict)
        self.assertEqual(headers.get("x-lamp-app-key"), APP_KEY)
        self.assertEqual(headers.get("x-lamp-user-id"), "user-42")

    def test_multimodal_artifacts_and_message_options(self) -> None:
        att = self.client.upload_attachment(PNG_BYTES, "image/png")
        self.assertEqual(att["attachment_id"], "att-1")
        req = self.srv.requests[-1]
        self._assert_auth(req)
        self.assertEqual(req["headers"]["content-type"], "image/png")
        self.assertEqual(req["raw"], PNG_BYTES)

        art = self.client.upload_artifact(SESSION_ID, PDF_BYTES, "application/pdf")
        self.assertEqual(art["artifact_id"], "art:1")
        self.assertEqual(self.srv.requests[-1]["headers"]["content-type"], "application/pdf")
        self.assertEqual(self.srv.requests[-1]["raw"], PDF_BYTES)

        self.assertEqual(self.client.get_artifact(SESSION_ID, "art:1")["mime_type"], "application/pdf")
        access = self.client.get_artifact_access(SESSION_ID, "art:1")
        self.assertIn("ticket=tok", access["url"])

        downloaded = self.client.download_artifact(SESSION_ID, "art:1")
        self.assertEqual(downloaded, PDF_BYTES)
        self._assert_auth(self.srv.requests[-1])

        selection = {
            "canvas_id": CANVAS_ID, "base_revision": 1, "start_line": 1, "end_line": 3, "selected_text": "hi",
        }
        self.client.send_agent_message(
            "assistant-one", "review", external_session_key="room-1", external_message_id="m-1",
            attachment_ids=["att-1"], canvas_selection=selection,
        )
        body = json.loads(self.srv.requests[-1]["raw"])
        self.assertEqual(body["attachment_ids"], ["att-1"])
        self.assertEqual(body["canvas_selection"], selection)

        self.client.send_message(
            SESSION_ID, "followup", external_message_id="m-2",
            attachment_ids=["att-1"], canvas_selection=selection,
        )
        body = json.loads(self.srv.requests[-1]["raw"])
        self.assertEqual(body["attachment_ids"], ["att-1"])
        self.assertEqual(body["canvas_selection"], selection)

    def test_download_artifact_blocks_cross_origin_and_redirects(self) -> None:
        for unsafe in (
            "https://evil.example/v1/agent-api/sessions/1/artifacts/a/content?ticket=x",
            "//evil.example/v1/agent-api/sessions/1/artifacts/a/content?ticket=x",
            "/v1/agent-api/../admin/secret",
            "/v1/other/path",
            "javascript:alert(1)",
        ):
            self.srv.access_url_override = unsafe
            with self.assertRaises(LamposError) as ctx:
                self.client.download_artifact(SESSION_ID, "art:1")
            self.assertEqual(ctx.exception.code, "invalid_response")

        self.srv.access_url_override = None
        self.srv.redirect_content = True
        with self.assertRaises(LamposError) as ctx:
            self.client.download_artifact(SESSION_ID, "art:1")
        self.assertEqual(ctx.exception.status, 302)

    def test_canvas_and_memory_and_context_mode(self) -> None:
        doc = self.client.get_canvas(CANVAS_ID, SESSION_ID, revision=1)
        self.assertEqual(doc["current_revision"], 1)
        self.assertEqual(self.srv.requests[-1]["query"], {"session_id": [SESSION_ID], "revision": ["1"]})

        updated = self.client.update_canvas(CANVAS_ID, SESSION_ID, "# Updated", 1, idempotency_key="idem-1")
        self.assertEqual(updated["current_revision"], 2)
        req = self.srv.requests[-1]
        self._assert_auth(req)
        self.assertEqual(req["headers"]["if-match"], '"1"')
        self.assertEqual(req["headers"]["idempotency-key"], "idem-1")
        self.assertEqual(json.loads(req["raw"]), {"content": "# Updated", "expected_revision": 1})

        page = self.client.list_canvas_revisions(CANVAS_ID, SESSION_ID, before=3, limit=10)
        self.assertEqual(page["next_before"], 2)
        self.assertEqual(self.srv.requests[-1]["query"], {"session_id": [SESSION_ID], "before": ["3"], "limit": ["10"]})

        core = self.client.get_core_memory(agent_id="assistant-one")
        self.assertEqual(core["version"], 3)
        self.assertEqual(self.srv.requests[-1]["query"], {"agent_id": ["assistant-one"]})

        self.client.update_core_memory(core_slots={"identity": "helper"}, agent_id="assistant-one", expected_version=3)
        self.assertEqual(
            json.loads(self.srv.requests[-1]["raw"]),
            {"core_slots": {"identity": "helper"}, "agent_id": "assistant-one", "expected_version": 3},
        )

        self.client.list_memories(q="tea", kind="SEMANTIC", limit=20, history=True, agent_id="assistant-one")
        self.assertEqual(self.srv.requests[-1]["query"], {
            "q": ["tea"], "kind": ["SEMANTIC"], "limit": ["20"], "history": ["true"], "agent_id": ["assistant-one"],
        })

        gmem = self.client.create_memory("Prefers concise answers")
        self.assertEqual(gmem["scope"], "USER_GLOBAL")
        amem = self.client.create_memory("Uses metric units", agent_id="assistant-one", salience=5)
        self.assertEqual(amem["scope"], "AGENT_SCOPED")

        with self.assertRaises(ValueError):
            self.client.create_memory("bad", scope="AGENT_ONLY")  # type: ignore[arg-type]
        with self.assertRaises(ValueError):
            self.client.create_memory("bad", scope="GLOBAL")  # type: ignore[arg-type]
        with self.assertRaises(ValueError):
            self.client.create_memory("bad", scope="USER_GLOBAL", agent_id="assistant-one")

        self.client.delete_memory(MEMORY_ID)
        self.assertEqual(self.srv.requests[-1]["method"], "DELETE")
        ev = self.client.list_memory_evidence(MEMORY_ID)
        self.assertEqual(ev["items"], [])

        # Event trigger context_mode
        self.client.create_event_trigger(
            "assistant-one", session_id=SESSION_ID, instruction="watch", operation_id="op-1",
            context_mode="SESSION_MEMORY",
        )
        self.assertEqual(json.loads(self.srv.requests[-1]["raw"])["context_mode"], "SESSION_MEMORY")
        self.client.create_event_trigger(
            "assistant-one", session_id=SESSION_ID, instruction="watch", operation_id="op-2",
        )
        self.assertNotIn("context_mode", json.loads(self.srv.requests[-1]["raw"]))
        with self.assertRaises(ValueError):
            self.client.create_event_trigger(
                "assistant-one", session_id=SESSION_ID, instruction="watch", operation_id="op-3",
                context_mode="INVALID",  # type: ignore[arg-type]
            )

    def test_calls_plan_steer_queue_hitl_preview_computer(self) -> None:
        call = self.client.start_call(SESSION_ID, mode="voice", transport="websocket", sync_call_context=True)
        self.assertEqual(call["call_id"], CALL_ID)
        self.assertEqual(json.loads(self.srv.requests[-1]["raw"]), {
            "mode": "VOICE_ONLY", "transport": "websocket", "sync_call_context": True, "binary_audio": False,
        })
        self.client.start_call(SESSION_ID, mode="video")
        self.assertEqual(json.loads(self.srv.requests[-1]["raw"])["mode"], "VIDEO_CALL")
        self.client.end_call(SESSION_ID, CALL_ID)
        self.assertEqual(self.srv.requests[-1]["method"], "DELETE")

        plan = self.client.get_session_plan(SESSION_ID, run_id=RUN_ID)
        self.assertEqual(plan["run_id"], RUN_ID)
        self.assertEqual(self.srv.requests[-1]["query"], {"run_id": [RUN_ID]})

        steer = self.client.steer_session(SESSION_ID, "focus on tests")
        self.assertEqual(steer["status"], "PENDING")
        self.assertTrue(self.srv.requests[-1]["headers"].get("idempotency-key"))

        queue = self.client.list_queue(SESSION_ID)
        self.assertEqual(len(queue), 1)

        run = self.client.decide_hitl(
            RUN_ID, "MODIFY_AND_APPROVE", interaction_id="int-1", call_id="c-1",
            modified_args={"x": 2},
        )
        self.assertEqual(run["status"], "RUNNING")
        self.assertEqual(json.loads(self.srv.requests[-1]["raw"]), {
            "interaction_id": "int-1", "call_id": "c-1", "decision": "MODIFY_AND_APPROVE",
            "modified_args": {"x": 2},
        })
        with self.assertRaises(ValueError):
            self.client.decide_hitl(RUN_ID, "APPROVE", interaction_id="int-1", call_id="c-1", feedback="no")

        preview = self.client.open_preview(SESSION_ID, RUN_ID, 42)
        self.assertEqual(preview["url"], "https://preview.example/p/42")

        self.assertEqual(self.client.computer_status(SESSION_ID)["active_lease_count"], 1)
        self.assertEqual(self.client.start_computer(SESSION_ID)["state"], "start")
        self.assertEqual(self.client.pause_computer(SESSION_ID)["state"], "pause")
        self.assertEqual(self.client.stop_computer(SESSION_ID)["state"], "stop")
        self.assertEqual(self.client.view_computer(SESSION_ID)["lease_id"], LEASE_ID)
        self.assertEqual(self.client.takeover_computer(SESSION_ID)["lease_id"], LEASE_ID)
        self.client.release_computer_lease(SESSION_ID, LEASE_ID)
        self.assertEqual(self.srv.requests[-1]["method"], "DELETE")


if __name__ == "__main__":
    unittest.main()
