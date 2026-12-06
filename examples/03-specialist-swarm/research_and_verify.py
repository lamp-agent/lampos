"""Triggers a parent agent turn that fans out to built-in LampOS specialists."""

import os
from lampos_sdk import LamposClient

client = LamposClient(os.environ.get("LAMPOS_URL", "http://127.0.0.1:8080"))
client.login_passwordless(handle=os.environ.get("LAMPOS_HANDLE", "architect"))
session_id = client.me()["primary_session"]["id"]

prompt = (
    "Delegate parallel research and verification: compare PostgreSQL pgvector HNSW "
    "with IVFFlat for 1536-dim halfvec embeddings under 100k vectors, and cross-verify "
    "every latency or recall claim before synthesizing a concise recommendation."
)
receipt = client.send_message(session_id, prompt, idempotency_key="swarm-demo-001")
print(f"Swarm parent run started: {receipt['run_id']}")

for ev in client.stream_session(session_id, after_seq=0):
    if ev.event == "agent.swarm.updated":
        print(f"\n[swarm] {ev.data}")
    elif ev.event == "agent.message.delta":
        print(ev.data.get("text", ""), end="", flush=True)
    elif ev.event in ("agent.run.completed", "agent.run.failed"):
        print(f"\n[{ev.event}]")
        break
