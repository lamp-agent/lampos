# 01 · Quickstart Chat & SSE Streaming

Start LampOS locally (`docker compose up -d` or `lampd --config lamp.local.yaml --roles=all`), then run either the TypeScript or Python example:

```bash
# Python
PYTHONPATH=../../sdk/python python3 chat.py

# TypeScript (after building sdk/typescript)
node chat.mjs
```
