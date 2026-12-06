import os
from lampos_sdk import LamposClient

base_url = os.environ.get("LAMPOS_URL", "http://127.0.0.1:8080")
handle = os.environ.get("LAMPOS_HANDLE", "developer")

client = LamposClient(base_url)
client.login_passwordless(handle=handle)
me = client.me()
session_id = me["primary_session"]["id"]

receipt = client.send_message(
    session_id,
    "Introduce yourself in two concise sentences and list three ways you can help.",
    idempotency_key="quickstart-001",
)
print(f"[run {receipt['run_id']}] ", end="", flush=True)

for ev in client.stream_session(session_id, after_seq=0):
    if ev.event == "agent.message.delta":
        print(ev.data.get("text", ""), end="", flush=True)
    elif ev.event in ("agent.run.completed", "agent.run.failed"):
        print(f"\n[{ev.event}]")
        break
