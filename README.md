<p align="center">
  <img src="docs/assets/lampos-banner.svg" alt="LampOS — Enterprise Self-Evolving Personal Agent OS" width="100%" />
</p>

<p align="center">
  <a href="README.md"><strong>English</strong></a> ·
  <a href="README.zh-CN.md">简体中文</a> ·
  <a href="docs/ARCHITECTURE.md">Architecture</a> ·
  <a href="docs/BENCHMARKS.md">Benchmarks</a> ·
  <a href="examples/">Examples</a>
</p>

<p align="center">
  <a href="https://github.com/lamp-agent/lampos/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/lamp-agent/lampos/ci.yml?branch=main&label=CI&style=flat-square" alt="CI Status"/></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-Apache_2.0-2bb87f?style=flat-square" alt="Apache 2.0 License"/></a>
  <img src="https://img.shields.io/badge/Go-1.24+-00ADD8?style=flat-square&logo=go&logoColor=white" alt="Go 1.24+"/>
  <img src="https://img.shields.io/badge/Next.js-16-000000?style=flat-square&logo=nextdotjs&logoColor=white" alt="Next.js 16"/>
  <img src="https://img.shields.io/badge/PostgreSQL-17_+_pgvector-336791?style=flat-square&logo=postgresql&logoColor=white" alt="PostgreSQL 17 + pgvector"/>
  <img src="https://img.shields.io/badge/Kubernetes-Helm_v3-326CE5?style=flat-square&logo=kubernetes&logoColor=white" alt="Helm v3"/>
</p>

---

**LampOS is a platform for creating, running and improving agents.** Publish an agent, test it against multi-turn conversations and compare revisions before a limited rollout. Your application server calls the Agent API and owns its customer-facing messages and presentation.

**Lumi** is the personal companion app included in this repository. It uses the public Agent API and maintains its own message ledger. You can select a creator-published companion as its home conversation. Run the Go services together with `lampd` or deploy them independently on Kubernetes.

## Did the cancellation actually work?

Open [the offline order demo](examples/order-demo/index.html) in a browser from your checkout. Select a scenario to inspect the tool receipts, inventory and notices. You can also run it at the command line with Go. Neither path requires an API key or a database.

```sh
go run ./cmd/lamp-eval demo
```

All three runs say “Order cancelled.” and match both tool calls. One leaves stock reserved. One succeeds. One sends two notices. The [grader](eval/graders/business_state.go) checks simulated records and counts effects using fixed tool receipts. [Write your own check](sdk/README.md#check-the-final-state-and-count-side-effects) and [verify live results during a canary](docs/BUSINESS_CANARY.md#verify-business-outcomes).

## Build and improve an agent

1. [Start the persistent workbench](#start-a-persistent-workbench). The Windows Personal launcher starts the evaluation service automatically; with standalone Compose, set `LAMP_EMBED_EVOLUTION=1`. Configure OpenAI, Anthropic, Gemini, or local Ollama via `lampd init` to evaluate live inference quality.
2. Create an agent in **Agent Hub** using the support triage example. In **Quality Studio**, publish the sample cases and inspect each answer, failure reason, step count and usage.
3. Grant your server access under **Business apps**. Run the [standalone business server](examples/business-server/README.md) or use the [SDK examples](examples/business-sdk/README.md). The server owns its customer identities, IM history and rendering.
4. Enable suggestion mode in **Evolution Lab**. Check training and holdout results before approving a trial. A suite with one distinct conversation supports baseline diagnosis only.

**Would your agent confirm an order before checking stock?** [Test tool dependencies offline](docs/RSI_ITERATION.md#offline-business-tool-trials) with simulated results. Set `stage` to `1` for two independent checks and `2` for confirmation. A correct final reply still fails if the model requests confirmation before it receives both results.

[SDK guide](sdk/README.md) · [Register Lumi with its own tests](examples/lumi/README.md) · [Business feedback and rollout](docs/BUSINESS_CANARY.md) · [Upgrade an existing database](docs/UPGRADE_0045.md) · [SDK compatibility](docs/SDK_COMPATIBILITY.md)

---

## A first session with Lumi

The workbench loads a Three.js scene when you sign in, start a conversation or join a voice call, with motion controls when you want stillness. The screenshots below show a local Chrome session exercising the interactive UI and built-in call previews.

<table>
  <tr>
    <td width="50%"><img src="docs/assets/ui-login.png" alt="Open a workspace" /><br/><sub>Open a workspace</sub></td>
    <td width="50%"><img src="docs/assets/ui-workbench.png" alt="Prepare the offline demo" /><br/><sub>Prepare the offline demo</sub></td>
  </tr>
  <tr>
    <td width="50%"><img src="docs/assets/ui-choice.png" alt="Choose an audience" /><br/><sub>Choose an audience</sub></td>
    <td width="50%"><img src="docs/assets/ui-canvas.png" alt="Edit the resulting canvas" /><br/><sub>Edit the resulting canvas</sub></td>
  </tr>
  <tr>
    <td width="50%"><img src="docs/assets/ui-voice-studio.png" alt="Choose how to share" /><br/><sub>Choose how to share</sub></td>
    <td width="50%"><img src="docs/assets/ui-voice-call.png" alt="Preview a conversation" /><br/><sub>Preview a conversation</sub></td>
  </tr>
</table>

---

## Working with Lumi

| Surface | What you can do |
| --- | --- |
| **Memory Studio** | Edit your core profile, search bilingual facts and procedures via hybrid CJK/EN reranked retrieval, explore the memory graph, and attach verifiable multimodal source anchors (`document_page`, `image_region`, `audio_video_span`, `artifact_chunk`). |
| **Connections Hub** | Link personal accounts with OAuth. Personal SaaS tools let Lumi find a Gmail message, schedule a Google Calendar event, open a GitHub or Linear issue, or append a note in Notion. |
| **Outbound MCP Hub** | Open **Connections → Plugins & MCP** to browse servers by category, check their transport and required environment variables, and install one for your account. |
| **Automations & Global Proactive Inbox** | Set one-time reminders, schedule recurring runs, coalesce incoming events, and review cross-session background proposals from a unified `/v1/inbox` feed with canonical SHA-256 `action_hash` integrity. |
| **Semantic approvals (HITL)** | Review the proposed action, target, account label, and draft payload before approving, editing, or rejecting it—from Lumi Workbench or directly in Telegram, Slack, and Feishu. |
| **Agent Hub** | Choose **Import SKILL.md** to preview and import an OpenClaw or Claude skill from a Markdown file or pasted text. From a terminal, run `lampd import-skill ./my-skill --out ./skills`. |
| **Voice & Video Studio** | Gemini Live streams audio and camera or screen frames over a provider WebSocket. For local voice, pair Ollama with Whisper for transcription and Piper or MOSS-TTS for speech through OpenAI-compatible endpoints. [Local voice stack preset](deploy/configs/lamp.voice-local.yaml) |
| **Messaging channels** | Connect WhatsApp through the Meta Cloud API or route inbound email through a signed webhook. Lumi replies in the originating chat or email thread. [Channel configuration examples](deploy/configs/lamp.production.example.yaml) |
| **Installable workbench (PWA)** | Install LampOS from a supported browser to open it in its own window. The service worker caches public app assets. Conversations and account requests use the network. |

---

## Start a persistent workbench

**Existing database?** Back up your data and follow the [0045 upgrade guide](docs/UPGRADE_0045.md). Complete the offline worker rollout before [editing generated guidance](docs/BOUNDED_OPTIMIZATION.md). [Reconcile an order after a lost acknowledgement](examples/order-ledger/README.md) to check your setup.

With local Docker and Compose 2.24+, double-click [LampOS.cmd](LampOS.cmd) on Windows or run `pwsh -File ./LampOS.ps1 -Interactive` to launch a persistent demo. See [Personal setup](docs/PERSONAL.md) for first sign-in and local Ollama.

After signing in to the demo, click **Prepare demo** and send `/demo launch`. Choose **Team pilot**, submit your answer and open the canvas. Edit and save the draft. The scripted planner exercises the actual run and revision APIs. Other messages echo back.

Compose starts three containers by default. `postgres` runs PostgreSQL 17 with pgvector, `lampd` runs the server, and `web` serves the workbench. Only the API and web ports are published on loopback. Back up both the database and the application volume, which holds identity keys, media, artifacts and skills.

The optional `cluster` profile starts Valkey and MinIO and initializes the bucket. To use them with `lampd`, configure `object_storage` and pass its credentials and `LAMP_VALKEY_URL` through a Compose override.

```bash
git clone https://github.com/lamp-agent/lampos.git
cd lampos
cp .env.example .env
# Set OPENAI_API_KEY in .env, or set LAMP_DEMO_MODE=1 for deterministic replies.
docker compose up -d --build --wait
docker compose exec lampd sed -n 's/^LAMP_PERSONAL_BOOTSTRAP_TOKEN=//p' /app/var/identity/.env
```

Open [the workbench](http://127.0.0.1:3000), use handle `personal`, and paste the private one-time ticket under **Add bootstrap token**. If you supplied your own `LAMP_PERSONAL_BOOTSTRAP_TOKEN`, use that value instead. To authorize another login, set a fresh random token of at least 32 bytes in `.env` and run `docker compose up -d --wait` again. Keep the app identity volume across upgrades.

- For local Ollama, set `LAMP_CONFIG_FILE=./deploy/configs/lamp.ollama.yaml` with demo mode off. Make the configured model reachable from the container.
- For another provider, start from a clean checkout with Go 1.24+ and run `go run ./cmd/lampd init --provider anthropic` **instead of copying** `.env.example`. This creates independent signing and encryption keys, `.env`, a persistent `lamp.compose.yaml` and a local memory-only `lamp.local.yaml`. Configure the selected API key in `.env` and run Compose. Use the ticket from that file. Other presets include `gemini`, `openai`, `ollama` and `loopback`.
- Compose runs forward migrations on an empty volume automatically. For existing deployments, back up your database and apply pending [migrations](deploy/postgres/migrations/); additive releases keep an `N-1 / N` rolling binary window (`0044–0045`). See [checkpoint upgrades](docs/RUN_CHECKPOINTS.md).
- The optional `voice`, `tracing`, and `search` profiles start infrastructure services configured in your deployment profile.

### Local UI fixture without Docker

```bash
go run ./cmd/lampd --config deploy/configs/lamp.loopback.yaml --roles=all
# In a second terminal with Node 24
cd web && npm ci && npm run dev
```

This loopback-only profile accepts a local handle and keeps Agent history in memory. Use Compose for restart recovery.

---

## Architecture

<p align="center">
  <img src="docs/assets/lampos-architecture.svg" alt="LampOS Distributed Architecture" width="100%" />
</p>

CI enforces package dependency boundaries and LOC cohesion budgets in [`internal/archtest`](internal/archtest/architecture_test.go) (`harness/store/{contracts,admission,memstore,pgstore}`, `harness/{compaction,builtins}`, and `gateway/{connectors,authn,agenteval,calls,internalrpc}`). See the [architecture overview](docs/ARCHITECTURE.md) and [decision records](docs/adr/) for the service contracts.

---

## What runs where

| Area | Implementation and boundaries |
| --- | --- |
| Execution | PostgreSQL stores run leases, checkpoints, and `session_write_fences` admission epochs with zero pinned physical DB connections during LLM streaming/tool waits. Batched `AppendRunEvents` delta writes paired with Valkey watermark pub/sub wakeups deliver low-latency streaming across replicas, while the runtime supports mid-turn working-memory compaction, deterministic `plan` completion verification, and staged `depends_on` Swarm DAGs. |
| Model continuity & routing | [Anthropic, OpenAI Responses and Gemini](providers/CONTINUATIONS.md) resume tool loops using provider-issued state, paired with bilingual ZH/EN + telemetry-calibrated model failover routing. |
| Memory | [Hybrid bilingual retrieval](harness/memory/README.md) fuses `pgvector` HNSW, CJK/EN term segmentation, Personalized PageRank, optional cross-encoder reranking, and multimodal evidence anchors (`document_page`, `image_region`, `audio_video_span`, `artifact_chunk`). Deleting a fact retires its tracked derivatives and closes citations atomically. |
| Tools and subscriptions | [MCP](harness/mcp/README.md) pools approved transports by owner. [Personal reports](docs/CONNECTOR_EVENTS.md) support signed GitHub issues and two fixed read-only Google snapshots. The background model cannot select accounts or write to these services. |
| Media and workspaces | [One-to-one calls](docs/adr/0005-unified-realtime-voice-video-and-barge-in.md) use WebSocket or LiveKit. The browser can send sampled JPEG frames when VP8 is unavailable. [Cloud and paired workspaces](computer/README.md) require separate setup. |
| Evolution | [Offline campaigns](docs/adr/0019-bounded-rsi-skill-crystallization-and-canary-arena.md) compare fixed and targeted cases. Creators can run a paired trial without reducing the promotion gates. Unverified scripts and browser programs cannot be promoted by this path. |

---

## Recorded benchmarks and `Chaos-AgentBench`

Every entry in the [full benchmark scorecard](docs/BENCHMARKS.md) includes exact model versions, hardware/infrastructure specs, and reproducible commands checked into the repository.

| Benchmark Category | Measured Result | Stack / Environment |
|---|---|---|
| [Model route review](docs/ROUTE_REVIEW.md) | One lost pass blocks the proposed switch even when total passes rise from seven to eight. Compare costs and p95 alongside task outcomes. | Synthetic local reports, no traffic changes |
| [Long tasks](docs/LONG_HORIZON.md) | At 20, 50 and 100 steps, a scripted reader recovered 2/2 requested records after worker takeover, up from 0/2 with recency alone. Each run wrote progress once. | 2,048-token context estimate, fixed seed, three question types |
| [One Agent or a swarm?](docs/SWARM_COMPARISON.md) | Both completed 36/36 dispatch trials. One Agent used 81 model steps, the swarm used 324. | Same scripted decisions, budgets and order records |
| **Six optional live-model scenarios** | Inspect plan completion, delegation, approvals, memory, information flow, and forks. For local receipt checks, run `go test -run "^TestScenario" ./internal/evalhost`. | [Scenario guide](docs/BENCHMARKS.md) |
| **Live Local LLM Suite (`qwen3.8:27b`)** | **`5 / 5 PASS`** · **`530.5 ms`** warm TTFT · **`94.7%`** prefix cache hit · autonomous `plan_write` → `plan_update` tool chaining | Real `lampd` + `lampos-sdk` + Ollama on RTX 4090 |
| **Horizontal Scale & Delta Fan-Out** | **`64` concurrent session writers** on `6`-conn PG pool (`0` pinned connections) · **`100 -> 5` PG write txns (`95%` reduction)** · **`2.73 ms`** Valkey SSE wake latency | PostgreSQL 17.12 + Valkey 8.1.3 |
| **Chaos & Resilience Drill (`lamp-eval drill`)** | **`21 / 21 PASS`** · **`3.121 ms`** IFC audit sync · `0` live shadow leaks · `DEFCON 2 → 0` brownout recovery | Isolated chaos & resilience suite |
| **pgvector HNSW ANN Search** | **`1.917 ms`** (`Index Scan using memories_embedding_hnsw_idx`) | PostgreSQL 17.12 + pgvector 0.8.7 (`halfvec(1536)`, 6k vectors) |
| **Firecracker MicroVM Filtered Egress** | **PASS (`6.99 s`)** cold boot + allowlist pass + non-allowlist drop | Linux KVM + Firecracker 1.18.0 + Jailer + `vsock` |
| **Eval Suites (`make eval-smoke`)** | **100% PASS** across `lamp-personal-bench` (9 tracks), `GAIA`, `Tau-Bench`, `LongMemEval`, `OSWorld`, `SWE-bench` | CI regression suite |
| **Built-In Gold Specialists (`baseline-check`)** | **`23 / 23 PASS`** across 5 specialists (`sys.deep-researcher`, `sys.cross-verifier`, `sys.code-reviewer`, `sys.travel-planner`, `sys.data-analyst`) | 5 official specialist suites |

---

## Official SDKs & Examples

These examples use the local UI fixture. For Compose, use `personal` and supply a fresh bootstrap ticket. See the [TypeScript](sdk/typescript/README.md) and [Python](sdk/python/README.md) SDK guides.

<details open>
<summary><strong>TypeScript SDK (<code>@lampos/sdk</code>)</strong></summary>

```ts
import { LamposClient } from "@lampos/sdk";

const client = new LamposClient({ baseUrl: "http://127.0.0.1:8080" });
await client.loginPasswordless({ handle: "alice" });
const me = await client.me();

const receipt = await client.sendMessage(
  me.primary_session.id,
  "Audit our PostgreSQL HNSW query plans and propose optimizations.",
  { idempotencyKey: "audit-001" },
);

for await (const ev of client.streamRun(receipt, { signal: AbortSignal.timeout(30_000) })) {
  if (ev.event === "agent.message.delta") process.stdout.write(String(ev.data.text ?? ""));
  if (ev.event === "agent.run.completed" || ev.event === "agent.run.failed") break;
}
```
</details>

<details>
<summary><strong>Python SDK (<code>lampos-sdk</code>)</strong></summary>

```python
from lampos_sdk import LamposClient

client = LamposClient("http://127.0.0.1:8080")
client.login_passwordless(handle="alice")
session_id = client.me()["primary_session"]["id"]

receipt = client.send_message(session_id, "Draft a zero-downtime migration checklist.", idempotency_key="mig-001")
for ev in client.stream_run(receipt):
    if ev.event == "agent.message.delta":
        print(ev.data.get("text", ""), end="", flush=True)
    elif ev.event in ("agent.run.completed", "agent.run.failed"):
        break
```
</details>

Explore all **6 runnable examples** in [`examples/`](examples/):
1. [`01-quickstart-chat`](examples/01-quickstart-chat/) — Streaming chat in Python & TypeScript
2. [`02-durable-crash-recovery`](examples/02-durable-crash-recovery/) — Idempotent submission & `Last-Event-ID` seamless resume
3. [`03-specialist-swarm`](examples/03-specialist-swarm/) — Parallel fan-out/fan-in to `sys.deep-researcher` & `sys.cross-verifier`
4. [`04-edge-local-coding`](examples/04-edge-local-coding/) — Controlled local repo editing, approved commands & port previews via `lamp-edge`
5. [`05-telegram-feishu-bot`](examples/05-telegram-feishu-bot/) — 24/7 Telegram, Slack, Discord & Feishu webhook configuration
6. [`06-custom-plugin-extension`](examples/06-custom-plugin-extension/) — Declarative `lamp-extension.yaml` tools & BFF UI cards

---

## Kubernetes & Production Deployment

Gateway, Runtime and Realtime share the `lampos` image. The chart starts each role separately with `--roles gateway`, `--roles harness` or `--roles realtime`. Split deployments require shared Valkey and object storage.

Provision the database, per-role credentials, TLS, ServiceMonitor CRD and two configuration files in the [Helm deployment guide](deploy/helm/lampos/README.md). Use a packaged chart from the matching GitHub Release or select an image tag you have published.

If your cluster cannot reach GHCR, [import the five OCI archives](deploy/OFFLINE_IMAGES.md) from the same release into your registry. Verify their checksums and pin the multi-platform image digests in `release.json`.

```bash
helm upgrade --install lampos ./deploy/helm/lampos \
  --namespace lampos --create-namespace \
  -f ./deploy/helm/lampos/values-production.yaml \
  --set-string global.imageTag="${LAMP_IMAGE_TAG:?set a published image version}"
```

See the [Production Readiness Checklist](docs/PRODUCTION_READINESS_CHECKLIST.md), [Computer Cluster Guide](computer/README.md), and [Incident & Degradation Runbook](docs/RUNBOOK_INCIDENT_AND_DEGRADATION.md).

---

## Contributing & License

We welcome contributions across providers, sandbox drivers, IM adapters, SDKs, and benchmark tracks!
- Read [`CONTRIBUTING.md`](CONTRIBUTING.md), [`AGENTS.md`](AGENTS.md), [`SECURITY.md`](SECURITY.md), and [`GOVERNANCE.md`](GOVERNANCE.md).
- Run `make lint && make build && make eval-smoke` before opening a PR.

Licensed under the **[Apache License 2.0](LICENSE)**.
