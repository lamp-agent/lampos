# Ambient Companion

Reference external application for long-horizon personal assistant workflows on LampOS. It authenticates exclusively through a tenant application key (`X-Lamp-App-Key` + `X-Lamp-User-ID`) and calls only public `/v1/agent-api/...` endpoints.

## Workflow

1. **Core & Fact Memory** — updates and reads the companion profile via `PUT`/`GET /v1/agent-api/memory/core`, adds and lists durable user facts via `POST`/`GET /v1/agent-api/memory/items`, checks provenance via `GET /v1/agent-api/memory/{memory_id}/evidence`, and cleans up via `DELETE /v1/agent-api/memory/items/{memory_id}`.
2. **Companion Session** — opens a direct session via `POST /v1/agent-api/agents/{agent_id}/messages` and waits for completion via `GET /v1/agent-api/runs/{run_id}`.
3. **Context-Aware Event Trigger** — registers an `EVENT_STREAM` trigger with `context_mode: "SESSION_MEMORY"` via `POST /v1/agent-api/triggers`, verifies listing via `GET /v1/agent-api/triggers`, and removes it with optimistic concurrency (`If-Match`) via `DELETE /v1/agent-api/triggers/{trigger_id}`.
   > **Note on background dispatch:** In `storage.driver: memory` mode, `lampd` advertises `pulse_config_only` so trigger configuration and `context_mode: "SESSION_MEMORY"` validation run offline without a database. Full background event delivery and proactive scheduling require PostgreSQL (`pulse_triggers` capability).
4. **Full-Duplex Voice Call Handshake** — mints a session-bound WebSocket voice call ticket via `POST /v1/agent-api/sessions/{session_id}/calls` (`201` with `call_id`, `token`, `signaling_url`) and terminates it cleanly via `DELETE /v1/agent-api/sessions/{session_id}/calls/{call_id}` (`204`).

## Verify Offline

Requires Python 3.10+ and a built `lampd` binary. Zero paid API calls or external services are used: `verify.py` starts a disposable loopback `lampd` in memory mode with `scripted-loopback` for realtime voice signaling and an embedded deterministic OpenAI-compatible HTTP fixture.

```sh
LAMP_TEST_LAMPD_BIN=/tmp/lampd python3 examples/08-ambient-companion/verify.py
```

Pass `--lampd /path/to/lampd` to override the binary location.

## Run Against a Live Gateway

```sh
export LAMP_BASE_URL=https://gateway.example.com
export LAMP_APP_KEY=<your-tenant-app-key>
export LAMP_AGENT_ID=dot-default
export LAMP_USER_ID=member-1
python3 examples/08-ambient-companion/app.py
```
