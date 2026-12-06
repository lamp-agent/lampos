# `lampos-sdk`

Official zero-dependency Python SDK for **LampOS** (`https://github.com/lamp-agent/lampos`).

## Install

```bash
pip install ./sdk/python
```

## Quickstart

```python
from lampos_sdk import LamposClient

client = LamposClient("http://127.0.0.1:8080")
client.login_passwordless(handle="alice")
me = client.me()

receipt = client.send_message(
    me["primary_session"]["id"],
    "Check our PostgreSQL latency metrics and summarize anomalies.",
    idempotency_key="msg-001",
)

for ev in client.stream_session(receipt["session_id"], after_seq=0):
    if ev.event == "agent.message.delta":
        print(ev.data.get("text", ""), end="", flush=True)
    if ev.event in ("agent.run.completed", "agent.run.failed"):
        break
```
