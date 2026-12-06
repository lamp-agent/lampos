"""Exercise public event streams against three scheduler processes and one runtime."""

import concurrent.futures
import contextlib
import json
import os
from pathlib import Path
import queue
import secrets
import subprocess
import tempfile
import threading

from phase4_recovery import ROOT, Model, base, call, check, cluster, database, free_ports, listen, start, until
from phase12_paas import BusinessReceiver, accepted, table_count


class WatchModel(Model):
    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.server.requests.put(body)
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        if "QUIET_CHECK" in json.dumps(body["messages"]):
            self.frame({"content": "private draft"}, None)
            self.frame({"tool_calls": [{"index": 0, "id": "silence-watch", "type": "function",
                        "function": {"name": "suppress_proactive_output",
                                     "arguments": '{"reason":"no change"}'}}]}, "tool_calls")
        else:
            self.frame({"content": "The threshold was crossed."}, "stop")
        self.wfile.write(b"data: [DONE]\n\n")


def scenario(work, dsn):
    with contextlib.ExitStack() as stack:
        model = stack.enter_context(listen(WatchModel, requests=queue.Queue()))
        token, signing = secrets.token_hex(32), secrets.token_hex(32)
        business = stack.enter_context(listen(BusinessReceiver, key=signing.encode(), deliveries=queue.Queue(),
                                              lock=threading.Lock(), received={}))
        ports = free_ports(3)
        for index, port in enumerate(ports):
            start(stack, work, "scheduler", "scheduler-" + str(index),
                  {"scheduler": {"listen": f"127.0.0.1:{port}", "poll_interval": "50ms"}},
                  {**os.environ, "LAMP_POSTGRES_DSN": dsn,
                   "LAMP_VALKEY_URL": "redis://" + os.environ["LAMP_TEST_VALKEY_ADDR"] + "/0",
                   "LAMP_IDENTITY_JWKS_FILE": str(work / "keys/jwks.json")})

        def configure(role, cfg, env):
            cfg["scheduler_url"] = base(ports[0])
            if role == "runtime":
                cfg["durable"].update(lease_ttl="30s", heartbeat_interval="2s")
                cfg["tenant_apps"] = [{"id": "watch-" + secrets.token_hex(5), "name": "Watch",
                    "api_key_env": "LAMP_WATCH_KEY", "allowed_agent_ids": ["dot-default"], "revision": 1,
                    "status": "ACTIVE", "webhook_url": base(business.server_port) + "/consume",
                    "webhook_signing_secret_env": "LAMP_WATCH_SIGNING"}]
                env.update(LAMP_WATCH_KEY=token, LAMP_WATCH_SIGNING=signing)

        runtime, _, gateway, _, _, launch = cluster(stack, work, dsn, "watch", model, configure)
        launch("runtime", "runtime", runtime)
        launch("gateway", "gateway", gateway)
        api = base(gateway) + "/v1/agent-api"
        headers = {"X-Lamp-App-Key": token, "X-Lamp-User-ID": "reader", "X-Lamp-Actor-ID": "reader"}
        session = accepted(api + "/agents/dot-default/messages", {
            "upsert_session": True, "external_session_key": "watch-room", "topology": "DIRECT",
            "external_message_id": "setup", "delivery_mode": "INGEST_ONLY", "text": "Watch my feed.",
            "participant": {"actor_id": "reader", "display_name": "Reader", "actor_type": "HUMAN"}
        }, headers)["session_id"]
        for instruction, count, terminal in [("QUIET_CHECK", 10, "COMPLETED_SUPPRESSED"),
                                              ("ALERT_CHECK", 1, "COMPLETED")]:
            trigger = call(api + "/triggers", headers=headers, data={"session_id": session,
                "agent_id": "dot-default", "kind": "EVENT_STREAM", "instruction": instruction,
                "coalesce_window_ms": 5000, "max_batch_size": count})
            ingress = api + "/triggers/" + trigger["id"] + "/events"
            def submit(i):
                return call(ingress, headers=headers, data={"external_event_id": f"event-{i:02d}",
                                                            "payload": {"observation": i}})
            with concurrent.futures.ThreadPoolExecutor(max_workers=count) as pool:
                list(pool.map(submit, range(count)))
            check(submit(0)["duplicate"], "replayed feed event was accepted twice")
            until(lambda: table_count(dsn, "SELECT count(*) FROM agent_runs WHERE status='" + terminal +
                "' AND origin='PROACTIVE_EVENT_BATCH'") == 1, "run reached " + terminal, 40)
            observed = json.dumps(model.requests.get(timeout=4)["messages"])
            check(all(f"event-{i:02d}" in observed for i in range(count)), "model missed a feed event")
            check(model.requests.empty(), "unexpected additional model call")
            shown = table_count(dsn, "SELECT count(*) FROM session_events WHERE role='assistant'")
            delivered = table_count(dsn, "SELECT count(*) FROM outbox_events")
            completed = table_count(dsn, "SELECT count(*) FROM run_stream_events WHERE event_type='turn.completed'")
            expected = int(terminal == "COMPLETED")
            check(shown == delivered == completed == expected, "incorrect history, journal, or notification count")
            if not expected:
                check(business.deliveries.empty(), "quiet run sent a business callback")
            check(table_count(dsn, "SELECT count(*) FROM run_stream_events WHERE event_type='text.delta'") == 0,
                  "a private proactive draft escaped into the public journal")
        until(lambda: business.deliveries.qsize() >= 2, "signed business callback and retry", 30)
        first, retry = business.deliveries.get_nowait(), business.deliveries.get_nowait()
        check(first[0] and retry == first, "retry changed the signature, event ID, or payload")
        event = json.loads(first[2])
        check(event["event_id"] == first[1] and event["session_id"] == session and
              event["event_type"] == "proactive.message" and event["payload"]["text"] ==
              "The threshold was crossed.", "business callback lost the actionable result")
        check(table_count(dsn, "SELECT count(*) FROM trigger_firings") == 2, "duplicate trigger firing")
        print(json.dumps({"scheduler_replicas": 3, "coalesced_events": 10, "suppressed_visible_events": 0,
                          "proactive_messages": 1, "firings": 2}))


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="lamp-pulse-") as directory, database() as dsn:
        work = Path(directory)
        subprocess.run(["go", "build", "-o", directory + "/", "./cmd/lamp-gateway",
                        "./cmd/lamp-runtime", "./cmd/lamp-scheduler"], cwd=ROOT, check=True)
        subprocess.run(["go", "run", "./deploy/identity", "-out", str(work / "keys")], cwd=ROOT, check=True)
        scenario(work, dsn)
