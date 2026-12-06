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

**LampOS** is an enterprise-grade, horizontally scalable, self-evolving **Personal Agent Operating System** written in Go and Next.js.

Most open-source agent frameworks run as fragile local scripts or single-process event loops. **LampOS** gives every user a persistent, multi-tenant AI companion (`Dot`) and specialist swarm backed by **PostgreSQL 17 durable execution leases**, **Firecracker/gVisor hardware-isolated sandboxes**, **LiveKit WebRTC full-duplex voice & video calls**, **4-layer bi-temporal Knowledge Graph memory**, and a **statistically gated Bounded Recursive Self-Improvement (RSI 2.0)** loop.

Scale from a **single binary (`lampd`)** on your laptop to **7 stateless Kubernetes microservices** serving thousands of concurrent tenants without rewriting a single agent.

---

## Live UI Showcase

Crafted with **Next.js 16**, **React 19**, **Tailwind CSS v4**, **Lucide**, **Canvas 2D audio-reactive visualization**, and bundled editorial typography (**Instrument Serif** + **Plus Jakarta Sans** + **JetBrains Mono**) with instant **Dark / Light** theme switching and a **`⌘K` Command Palette**.

<table>
  <tr>
    <td width="50%"><img src="docs/assets/ui-workbench.png" alt="LampOS Personal Dot Workbench" /><br/><sub><strong>Personal Dot Workbench</strong> · Editorial chat, starter workflows, ⌘K palette &amp; live task dock</sub></td>
    <td width="50%"><img src="docs/assets/ui-voice-studio.png" alt="LampOS Voice & Video Studio" /><br/><sub><strong>Voice &amp; Video Studio</strong> · Dedicated LiveKit WebRTC multimodal hub with instant UI preview</sub></td>
  </tr>
  <tr>
    <td width="50%"><img src="docs/assets/ui-voice-call.png" alt="LampOS Spatial Voice Call" /><br/><sub><strong>Spatial Full-Duplex Voice Call</strong> · 48-bar acoustic orb, live captions &amp; barge-in interrupt</sub></td>
    <td width="50%"><img src="docs/assets/ui-video-call.png" alt="LampOS Screen Co-Pilot & Video Call" /><br/><sub><strong>Video Call &amp; Screen Co-Pilot</strong> · 16:9 shared screen, Dot PiP orb &amp; floating control dock</sub></td>
  </tr>
</table>

---

## Why LampOS?

| Capability | **LampOS** | OpenClaw / Local Assistants | LangGraph / CrewAI | Dify / Coze | OpenHands / Computer Agents |
|---|:---:|:---:|:---:|:---:|:---:|
| **Multi-Tenant Horizontal Scale-Out** | **Native** (PG17 Leases + Valkey Cluster + 7 K8s services) | Single-user local daemon | Framework only | Workflow SaaS | Per-session worker |
| **Durable Crash Recovery & Rewind** | **Fenced PG epochs + zero-copy Fork & CAS Rewind** | Manual restart | Checkpointer only | Basic retry | Container restart |
| **Hard Sandbox Isolation + Egress** | **Firecracker vsock + gVisor + Docker + Edge RW/Exec** | Local host shell | Bring your own | Code node only | Docker sandbox |
| **Full-Duplex Voice & Video Calls** | **Native LiveKit WebRTC (Opus+VP8) + Semantic EOU** | External plugins | None | Voice TTS/ASR only | None |
| **Cognitive Memory Architecture** | **4-Layer Bi-Temporal KG + 2-Hop PPR + pgvector HNSW** | Markdown files | Vector store / KV | RAG knowledge base | Short context |
| **Self-Evolution (Bounded RSI)** | **Seccomp Skill Synth + Pareto Arena + SPRT Canary** | None | None | Manual prompt edit | None |
| **Zero-Trust Security & Compliance** | **IFC Taint Tracking + DEFCON + OIDC SSO + GDPR Saga** | Host trust | DIY | RBAC only | Container isolation |
| **24/7 IM Channels & Open Interop** | **Telegram · Slack · Discord · Feishu + MCP + A2A** | IM plugins | Custom integrations | Webhooks | GitHub / CLI |

---

## 60-Second Quickstart

### Option 1 · One-Command Docker Compose (Recommended)

Boots PostgreSQL 17 (`pgvector`, 29 versioned migrations), Valkey 8, MinIO CAS, `lampd`, and the LampOS Next.js Workbench:

```bash
git clone https://github.com/lamp-agent/lampos.git
cd lampos
cp .env.example .env
# Edit .env with your OPENAI_API_KEY, ANTHROPIC_API_KEY, or GEMINI_API_KEY
docker compose up -d
```

Open **[http://localhost:3000](http://localhost:3000)** and sign in with handle `personal`!

> **Optional profiles:** Add `--profile voice` for local LiveKit WebRTC SFU, `--profile tracing` for Jaeger OTLP traces, or use `deploy/configs/lamp.ollama.yaml` for 100% offline GPU inference with Ollama.

### Option 2 · Interactive Zero-Boilerplate CLI (`lampd init`)

Generate cryptographic Ed25519 signing keys, envelope KEKs, `.env`, and a validated `lamp.local.yaml` in one command:

```bash
go run ./cmd/lampd init --provider anthropic   # supports: openai | anthropic | gemini | ollama | loopback
go run ./cmd/lampd --config lamp.local.yaml --roles=all
```

### Option 3 · Zero-API-Key Offline Workbench (30 Seconds)

Try the full UI, Canvas co-editing, Plan/Swarm tracker, and Evolution Lab with zero external keys:

```bash
go run ./cmd/lampd --config deploy/configs/lamp.loopback.yaml --roles=all
# In a second terminal (Node 24+ recommended):
cd web && npm ci && npm run dev
```

---

## Architecture

<p align="center">
  <img src="docs/assets/lampos-architecture.svg" alt="LampOS Distributed Architecture" width="100%" />
</p>

Every service boundary is enforced in CI by [`internal/archtest`](internal/archtest/architecture_test.go) and documented in [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) and 28 Architecture Decision Records ([`docs/adr/`](docs/adr/)).

---

## Six SOTA Engineering Pillars

### 1. Zero-State Horizontal Scale-Out & Hard Sandboxing
- **PostgreSQL 17 + `pgvector` HNSW**: Single authoritative store with `halfvec(1536)` cosine HNSW index (`1.917 ms` on 6k vectors), stream archival watermarks, and zero-downtime migration linting (`0001`–`0029`).
- **Fully Externalized Runtime State**: MCP Streamable HTTP sessions, Drill contexts, Edge peer routing, and Valkey Cluster (`ForEachMaster`) GDPR cache erasure run cleanly across replicated pods.
- **Hardware-Isolated Sandboxes**: Default-deny networking with `egress_mode: filtered` across **Firecracker 1.18+ microVMs (`vsock` + `SO_PEERCRED` host guard)**, **gVisor `runsc`**, and Docker.
- **Controlled Local Workstation Pairing (`lamp-edge`)**: Outbound Ed25519 Yamux tunnel with opt-in `--allow-write` (pre-mutation shadow checkpoints), `--allow-exec` (no-shell argv-digest Passport + HITL approval), and `--allow-preview-ports`.

### 2. Multi-Provider Native Protocols & 4-Layer Bi-Temporal Memory
- **Native Flagship Adapters**: First-class **Anthropic Messages** (4-breakpoint prompt caching + extended thinking), **Google Gemini** (chat + 1536-dim embeddings), **OpenAI Responses + Chat + Realtime**, and hardened **Ollama / vLLM / DeepSeek / Qwen** endpoints behind a deterministic role/cost **Smart Model Router**.
- **4-Layer Cognitive Memory**:
  1. **4 KiB Always-In-Prompt Core Block** (user persona & active preferences)
  2. **Episodic Memory** (salience-weighted + `pgvector` HNSW cosine search)
  3. **Procedural Memory** (reusable workflows woven from successful runs)
  4. **Bi-Temporal Knowledge Graph** (`valid_from` / `valid_to` entities & edges queried via **2-hop Personalized PageRank + RRF fusion** and refined by **Sleep-Time Consolidation**).

### 3. Hybrid Computer-Use & Full-Duplex LiveKit WebRTC
- **Hybrid Browser & OS GUI Grounding**: Compact Accessibility Tree (`@eN` refs) fused with **Set-of-Mark (SoM)** visual overlays, real CDP mouse/keyboard events piercing closed Shadow DOM & OOPIF iframes, plus full **X11 / AT-SPI OS desktop control** and an upgraded **OSWorld** adapter.
- **Full-Duplex LiveKit WebRTC Calls**: Sub-second bidirectional **Opus audio + VP8 video frames** over LiveKit SFU with adaptive noise-floor + ZCR multi-feature VAD, **EN/ZH semantic end-of-utterance (EOU) turn-taking**, barge-in cancellation, and per-call soft cost quotas.

### 4. Bounded Recursive Self-Improvement (RSI 2.0)
- **Sandbox-Verified Executable Skill Synthesis**: Automatically distills recurring failure modes into immutable CAS Python skills validated by a fail-closed AST linter and a **Linux namespace + `libseccomp` network-disabled verifier**.
- **Counterfactual Rubric Mining**: Turns human `USER_REWIND`, mid-run `USER_STEER_CORRECTION`, and `HITL_ARGS_MODIFIED` actions into graded regression suites.
- **Anti-Overfitting Pareto Arena & SPRT Canary**: Evaluates candidates across a **25% hidden holdout split** and 4-objective Pareto frontier (accuracy, safety, cost, latency), gating rollouts via **Newcombe-Wilson 95% CI** and **always-valid SPRT martingale** auto-rollback.
- **Online Fast-Loop Reflexion**: Immediate intra-session self-critique recovery without polluting canonical history.

### 5. Enterprise IAM, OAuth Token Vault & 24/7 IM Channels
- **Native OIDC PKCE/JWKS SSO** and **Organization / Workspace RBAC** (`owner` / `admin` / `member` / `viewer`).
- **Envelope-Encrypted Personal OAuth Token Vault**: Stores user tokens wrapped via KMS/local KEKs and mints short-lived, scope-narrowed tool leases on demand — raw refresh tokens never enter model context.
- **Native IM Connectors**: Signed webhook ingress & durable outbox replies for **Telegram**, **Slack**, **Discord**, and **Feishu (Lark)**.
- **Zero-Trust Security**: Information Flow Control (IFC) taint tracking, isolated Intent Verifier, `DEFCON` graceful degradation controller, and a fenced cross-plane **GDPR Erasure Saga** emitting signed compliance receipts.

### 6. Cloud-Native Production Delivery
- Multi-stage distroless **Dockerfiles** (`Dockerfile`, `web/Dockerfile`), production **Helm v3 chart** (`deploy/helm/lampos/` with HPA, PodDisruptionBudgets, ServiceMonitors, and Grafana dashboard JSON), and **OpenTelemetry / Prometheus / Langfuse** end-to-end trace waterfalls.

---

## Verified Benchmarks & `Chaos-AgentBench`

Full methodology, exact telemetry, and reproduction commands live in **[`docs/BENCHMARKS.md`](docs/BENCHMARKS.md)**.

| Benchmark Category | Measured Result | Stack / Environment |
|---|---|---|
| **Live Local LLM Suite (`qwen3.8:27b`)** | **`5 / 5 PASS`** · `530.5 ms` warm TTFT · **`94.7%`** prefix cache hit · autonomous `plan_write` → `plan_update` tool chaining | Real `lampd` + `lampos-sdk` + Ollama on RTX 4090 |
| **Chaos & Resilience Drill (`lamp-eval drill`)** | **`21 / 21 PASS`** · **`2.265 ms`** IFC audit sync · `0` live shadow leaks · `DEFCON 2 → 0` brownout recovery | Deterministic hermetic chaos fixtures |
| **pgvector HNSW ANN Search** | **`1.917 ms`** (`Index Scan using memories_embedding_hnsw_idx`) | PostgreSQL 17.12 + pgvector 0.8.7 (`halfvec(1536)`, 6k vectors) |
| **Firecracker MicroVM Filtered Egress** | **PASS (`6.99 s`)** cold boot + allowlist pass + non-allowlist drop | Linux KVM + Firecracker 1.18.0 + Jailer + `vsock` |
| **Eval Adapters (`make eval-smoke`)** | **100% Gate PASS** across `lamp-personal-bench` (9 tracks), `GAIA`, `Tau-Bench`, `LongMemEval`, `OSWorld`, `SWE-bench` | Deterministic CI regression suite |
| **Built-In Gold Specialists (`baseline-check`)** | **`23 / 23 PASS`** across 5 specialists (`sys.deep-researcher`, `sys.cross-verifier`, `sys.code-reviewer`, `sys.travel-planner`, `sys.data-analyst`) | Frozen corpus + SHA-256 verification |

---

## Official SDKs & Examples

Zero-dependency typed clients verified directly against the live `lampd` Gateway SSE wire protocol:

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

for await (const ev of client.streamSession(receipt.session_id, { afterSeq: 0 })) {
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
for ev in client.stream_session(session_id, after_seq=0):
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

Deploy all 7 stateless services with HPA, PDBs, Prometheus `ServiceMonitor`, and a pre-built Grafana overview dashboard:

```bash
helm upgrade --install lampos ./deploy/helm/lampos \
  --namespace lampos --create-namespace \
  -f ./deploy/helm/lampos/values-production.yaml
```

See the [Production Readiness Checklist](docs/PRODUCTION_READINESS_CHECKLIST.md), [Computer Cluster Guide](computer/README.md), and [Incident & Degradation Runbook](docs/RUNBOOK_INCIDENT_AND_DEGRADATION.md).

---

## Contributing & License

We welcome contributions across providers, sandbox drivers, IM adapters, SDKs, and benchmark tracks!
- Read [`CONTRIBUTING.md`](CONTRIBUTING.md), [`AGENTS.md`](AGENTS.md), [`SECURITY.md`](SECURITY.md), and [`GOVERNANCE.md`](GOVERNANCE.md).
- Run `make lint && make build && make eval-smoke` before opening a PR.

Licensed under the **[Apache License 2.0](LICENSE)**.
