import http.server
import json
import threading
import unittest

from lampos_sdk import LamposClient


class MockGatewayHandler(http.server.BaseHTTPRequestHandler):
    refreshed = False
    last_event_id_seen = None

    def log_message(self, format, *args):
        return

    def _read_json(self):
        length = int(self.headers.get("Content-Length", "0"))
        if length == 0:
            return {}
        return json.loads(self.rfile.read(length).decode("utf-8"))

    def _write_json(self, status, payload):
        raw = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_POST(self):
        body = self._read_json()
        if self.path == "/v1/auth/passwordless":
            self._write_json(200, {"access_token": "tok-1", "refresh_token": "ref-1"})
            return
        if self.path == "/v1/auth/refresh":
            type(self).refreshed = True
            self._write_json(200, {"access_token": "tok-2", "refresh_token": "ref-2"})
            return
        if self.path == "/v1/agent-api/sessions/s-1/messages":
            self._write_json(202, {"run_id": "r-1", "session_id": "s-1", "stream_url": "/v1/agent-api/sessions/s-1/stream"})
            return
        if self.path == "/v1/agent-api/runs/r-1/hitl":
            self._write_json(200, {"accepted": True, "decision": body.get("decision")})
            return
        if self.path == "/v1/agent-api/sessions/s-1/rewind":
            self._write_json(200, {"stage": "COMPLETED", "target_seq_no": body.get("target_seq_no")})
            return
        self._write_json(404, {"error": "not_found"})

    def do_GET(self):
        if self.path == "/v1/me":
            if self.headers.get("Authorization") == "Bearer tok-1" and not type(self).refreshed:
                self._write_json(401, {"code": "token_expired"})
                return
            self._write_json(200, {
                "user": {"id": "u-1", "tenant_id": "t-1"},
                "dot": {"id": "d-1", "user_id": "u-1"},
                "primary_session": {"id": "s-1", "agent_id": "dot-default", "agent_version": 1},
            })
            return
        if self.path.startswith("/v1/agent-api/sessions/s-1/stream"):
            type(self).last_event_id_seen = self.headers.get("Last-Event-ID")
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            payload = (
                ": connected\n\n"
                'id: 21\nevent: agent.message.delta\ndata: {"seq_no":21,"session_id":"s-1","run_id":"r-1","type":"agent.message.delta","data":{"step":1,"text":"Hello "}}\n\n'
                'id: 22\nevent: agent.message.delta\ndata: {"seq_no":22,"session_id":"s-1","run_id":"r-1","type":"agent.message.delta","data":{"step":1,"text":"LampOS"}}\n\n'
                'id: 23\nevent: agent.run.completed\ndata: {"seq_no":23,"session_id":"s-1","run_id":"r-1","type":"agent.run.completed","data":{"step":1,"text":"Hello LampOS"}}\n\n'
            ).encode("utf-8")
            self.wfile.write(payload)
            return
        if self.path == "/v1/connectors":
            self._write_json(200, {"connections": [{"connection_id": "conn-1", "provider": "slack", "scopes": ["chat:write"], "status": "ACTIVE"}]})
            return
        self._write_json(404, {"error": "not_found"})


class TestLamposClient(unittest.TestCase):
    def setUp(self):
        MockGatewayHandler.refreshed = False
        MockGatewayHandler.last_event_id_seen = None
        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), MockGatewayHandler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.base_url = f"http://127.0.0.1:{self.server.server_address[1]}"

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()

    def test_full_client_flow(self):
        client = LamposClient(self.base_url)
        client.login_passwordless(handle="alice")
        me = client.me()
        self.assertEqual(me["primary_session"]["id"], "s-1")
        self.assertEqual(client.access_token, "tok-2")

        receipt = client.send_message("s-1", "hello", idempotency_key="idem-1")
        self.assertEqual(receipt["run_id"], "r-1")

        events = list(client.stream_session("s-1", last_event_id="20"))
        self.assertEqual(len(events), 3)
        self.assertEqual(MockGatewayHandler.last_event_id_seen, "20")
        self.assertEqual(events[0].data["text"] + events[1].data["text"], "Hello LampOS")

        hitl = client.approve_hitl("r-1", "int-1", "APPROVE")
        self.assertTrue(hitl["accepted"])

        rewound = client.rewind_session("s-1", operation_id="rw-1", mode="BOTH", target_seq_no=20)
        self.assertEqual(rewound["stage"], "COMPLETED")

        conns = client.list_connectors()
        self.assertEqual(conns[0]["provider"], "slack")


if __name__ == "__main__":
    unittest.main()
