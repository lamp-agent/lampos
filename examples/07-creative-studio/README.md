# Creative Studio

Reference external application for multimodal creative workflows on LampOS. It authenticates exclusively through a tenant application key (`X-Lamp-App-Key` + `X-Lamp-User-ID`) and calls only public `/v1/agent-api/...` endpoints.

## Workflow

1. **Upload Reference Media** — uploads a PNG reference image via `POST /v1/agent-api/attachments`.
2. **Multimodal Generation Turn** — submits a turn with `attachment_ids` to `POST /v1/agent-api/agents/{agent_id}/messages`, triggering image generation (`generate_media`) and brief creation (`canvas_create`).
3. **Run & Event Sync** — polls `GET /v1/agent-api/runs/{run_id}` until completion and reads `GET /v1/agent-api/sessions/{session_id}/events` to resolve the generated artifact and canvas IDs.
4. **Collaborative Canvas Editing** — reads the draft via `GET /v1/agent-api/canvases/{canvas_id}?session_id=...`, appends review notes with optimistic concurrency (`If-Match` + `Idempotency-Key`) via `PUT /v1/agent-api/canvases/{canvas_id}?session_id=...`, and inspects history via `GET /v1/agent-api/canvases/{canvas_id}/revisions?session_id=...`.
5. **Artifact Download** — mints a short-lived signed URL via `GET /v1/agent-api/sessions/{session_id}/artifacts/{ref}/access`, fetches the bytes from the returned `/content?ticket=...` link, and verifies the PNG magic header.

## Verify Offline

Requires Python 3.10+ and a built `lampd` binary. Zero paid API calls or external services are used: `verify.py` starts a disposable loopback `lampd` in memory mode with `media-mock` and an embedded deterministic OpenAI-compatible HTTP fixture (`daily_token_quota: 0`, since plain `openai-chat` fixtures do not expose a visual token upper bound for multimodal attachments).

```sh
LAMP_TEST_LAMPD_BIN=/tmp/lampd python3 examples/07-creative-studio/verify.py
```

Pass `--lampd /path/to/lampd` to override the binary location.

## Run Against a Live Gateway

```sh
export LAMP_BASE_URL=https://gateway.example.com
export LAMP_APP_KEY=<your-tenant-app-key>
export LAMP_AGENT_ID=dot-default
export LAMP_USER_ID=designer-1
python3 examples/07-creative-studio/app.py
```
