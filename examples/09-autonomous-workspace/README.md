# Autonomous Workspace

Reference external application for multi-step autonomous task execution on LampOS. It authenticates exclusively through a tenant application key (`X-Lamp-App-Key` + `X-Lamp-User-ID`) and calls only public `/v1/agent-api/...` endpoints.

## Workflow

1. **Start Specialist Run** — submits a task request to `POST /v1/agent-api/agents/{agent_id}/messages`, triggering creation of a structured multi-step plan via `plan_write`.
2. **Read Structured Plan** — polls `GET /v1/agent-api/sessions/{session_id}/plan` to inspect the active goal and ordered task items.
3. **Mid-Run Course Correction** — submits an idempotent steering directive (`Idempotency-Key`) via `POST /v1/agent-api/sessions/{session_id}/steer` while the run is in flight, then inspects `GET /v1/agent-api/sessions/{session_id}/queue`.
4. **Deliverable Upload & Verification** — uploads a ZIP deliverable (`application/zip`) via `POST /v1/agent-api/sessions/{session_id}/artifacts`, reads metadata via `GET /v1/agent-api/sessions/{session_id}/artifacts/{ref}`, downloads bytes through `/access` -> `/content?ticket=...`, and asserts SHA-256 equality.
5. **Computer/Sandbox Contract Probe** — checks `GET /v1/agent-api/sessions/{session_id}/computer`, accepting `200` when the sandbox backend is enabled or `503`/`404` when disabled, and confirming it is never auth-blocked (`403`).

## Verify Offline

Requires Python 3.10+ and a built `lampd` binary. Zero paid API calls or external services are used: `verify.py` starts a disposable loopback `lampd` in memory mode with `dev_mock_hands: true` and an embedded deterministic OpenAI-compatible HTTP fixture.

```sh
LAMP_TEST_LAMPD_BIN=/tmp/lampd python3 examples/09-autonomous-workspace/verify.py
```

Pass `--lampd /path/to/lampd` to override the binary location.

## Run Against a Live Gateway

```sh
export LAMP_BASE_URL=https://gateway.example.com
export LAMP_APP_KEY=<your-tenant-app-key>
export LAMP_AGENT_ID=dot-default
export LAMP_USER_ID=operator-1
python3 examples/09-autonomous-workspace/app.py
```
