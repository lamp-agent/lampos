"""Demonstrates idempotent submission and resumable SSE streaming with Last-Event-ID."""

import os
import time
from lampos_sdk import LamposClient

base_url = os.environ.get("LAMPOS_URL", "http://127.0.0.1:8080")
client = LamposClient(base_url)
client.login_passwordless(handle=os.environ.get("LAMPOS_HANDLE", "ops-engineer"))
session_id = client.me()["primary_session"]["id"]

# Safe to retry with the same Idempotency-Key even across network timeouts or pod restarts.
receipt = client.send_message(
    session_id,
    "Draft a 3-step zero-downtime PostgreSQL migration checklist.",
    idempotency_key="durable-demo-001",
)
run_id = receipt["run_id"]
print(f"Submitted durable run {run_id}")

last_event_id = None
for attempt in range(1, 4):
    try:
        for ev in client.stream_session(session_id, last_event_id=last_event_id):
            if ev.id:
                last_event_id = ev.id
            if ev.event == "agent.message.delta":
                print(ev.data.get("text", ""), end="", flush=True)
            elif ev.event in ("agent.run.completed", "agent.run.failed") or (
                ev.event == "agent.run.status" and ev.data.get("status") in ("COMPLETED", "FAILED", "CANCELED")
            ):
                run = client.get_run(run_id)
                print(
                    f"\nFinal status={run['status']} step={run['checkpoint_step']} "
                    f"lease_epoch={run['lease_epoch']} takeovers={run.get('crash_takeover_count', 0)}"
                )
                raise SystemExit(0)
    except Exception as exc:
        print(f"\n[attempt {attempt}] stream interrupted ({exc}); resuming from Last-Event-ID={last_event_id}")
        time.sleep(1.0)
