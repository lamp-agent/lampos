# LampOS Workbench (`@lampos/web`)

Modern Next.js 16 + React 19 + Tailwind CSS v4 frontend for **LampOS**.

## Quickstart

Requires **Node.js 24 LTS** (or 22.12+). Start `lampd` locally (`go run ./cmd/lampd --config deploy/configs/lamp.loopback.yaml --roles=all`), then launch the workbench:

```sh
npm ci
npm run dev
```

Open [http://127.0.0.1:3000](http://127.0.0.1:3000). The Next.js rewrite automatically proxies `/bff/v1/*` to `LAMP_APP_URL` (default `http://127.0.0.1:8080`).

For production builds:

```sh
npm run typecheck
npm run build
npx next start --hostname 0.0.0.0
```

In split deployments, set `LAMP_APP_URL` to your `lamp-app` origin before building and disable proxy response buffering on `/bff/v1` for SSE and WebSocket upgrades.

For browser single sign-on, register `https://<workbench-host>/sso/v1/auth/oidc/<provider>/callback` as the provider's redirect URL and use the same URL for its gateway `redirect_url`. Route `/sso/` to the workbench. The workbench passes the callback to the BFF and opens the signed-in session.

---

## Core Surfaces

- **Lumi Chat (`/`)** — Primary personal companion workspace with streaming Markdown, syntax-framed code & HTML/JSON previews, rich cards, inline HITL approvals, Turn Queue, mid-run `Steer now` (`Shift+Enter`), zero-copy **Fork** & **Rewind**, co-editing **Canvas**, and 350 ms speculative prewarming.
- **Voice & Video Studio** — Dedicated real-time calling hub powered by LiveKit WebRTC SFU (with automatic WebSocket fallback), 60fps 48-bar Canvas 2D acoustic orb, 16:9 camera & screen co-pilot stage, floating live captions, barge-in interruption, and saved recording playback.
- **Cloud Computer & Edge** — Full-stage isolated cloud desktop viewport (noVNC live takeover, wake/pause controls) paired with local workstation management (`lamp-edge`).
- **Agent Hub & Evolution Lab** — Browse/install companions and specialists, author versioned blueprints, mount official `sys.*` specialists, configure MCP/A2A endpoints and declarative extensions, and inspect Bounded RSI 2.0 candidate diffs, Pareto scores, and canary rollouts.
- **Mission Control** — Live fleet KPI strip, Action Required HITL inbox, active/recent run monitors, and recursive OpenTelemetry cost & latency waterfalls.
- **Memory Studio, Connections, Automations & Pulse, and Settings** — Edit memory, manage integrations, schedule agent work, and administer your workspace from the sidebar or Command Palette.
- **Evaluations (`/eval`)** — Benchmark leaderboard, variant comparison diffs, and case-level failure trace inspector.
- **Global Navigation** — Press `⌘K` / `Ctrl+K` anywhere to open the Command Palette, or toggle Dark / Light themes from the sidebar footer.

---

## Browser E2E Verification

All browser suites run against Chromium via Playwright (`LAMP_UI_PLAYWRIGHT`):

```sh
node tests/interactive-browser.cjs
node tests/call-browser.cjs
node tests/agent-hub-browser.cjs
node tests/specialists-browser.cjs
node tests/evolution-browser.cjs
node tests/interop-browser.cjs
node tests/plugins-browser.cjs --start-web
node tests/timeline-browser.cjs
node tests/canvas-browser.cjs
node tests/prewarm-browser.cjs
node tests/eval-browser.cjs
```
