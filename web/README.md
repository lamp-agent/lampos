# LampOS Workbench (`@lampos/web`)

Modern Next.js 16 + React 19 + Tailwind CSS v4 frontend for **LampOS**.

## Quickstart

Requires **Node.js 24 LTS** (or 22.12+). Start `lampd` locally (`go run ./cmd/lampd --config deploy/configs/lamp.loopback.yaml --roles=all`), then launch the workbench:

```sh
npm ci
npm run dev
```

Open [http://127.0.0.1:3000](http://127.0.0.1:3000). The [Next.js Proxy](proxy.ts) forwards `/bff/v1/*` to `LAMP_APP_URL` (default `http://127.0.0.1:8080`). For another browser address set `LAMP_WORKBENCH_ORIGIN` to its exact origin on Gateway and Realtime, or on the combined `lampd`, before opening a call or desktop.

In the loopback profile, enter a fresh handle and click **Prepare demo**. Review the draft command `/demo launch` and press Send. Pick **Team pilot**, then **Send answer**. Open the canvas, change the brief and save revision 2. The planner uses a deterministic script. The plan, user decision, task events and canvas revisions go through the real BFF. The local development profile keeps them in memory. [Personal mode](../docs/PERSONAL.md) persists them across restarts.

For production builds:

```sh
npm run typecheck
npm run build
npx next start --hostname 0.0.0.0
```

In split deployments, set `LAMP_APP_URL` to your `lamp-app` origin at runtime. The standalone image uses the Next.js Proxy to resolve this origin per request. Disable ingress response buffering on `/bff/v1` for SSE and WebSocket upgrades.

For browser single sign-on, register `https://<workbench-host>/sso/v1/auth/oidc/<provider>/callback` as the provider's redirect URL and use the same URL for its gateway `redirect_url`. Route `/sso/` to the workbench. The workbench passes the callback to the BFF and opens the signed-in session.

---

## Core Surfaces

- **Inbox & approvals** — Open your personal inbox from the sidebar or the Command Palette. Pending actions with the nearest deadlines appear first. The chat bell goes straight to approvals when a decision is waiting. Otherwise, it shows updates from the current conversation when available.
- **Lumi Chat (`/`)** — Primary personal companion workspace with streaming Markdown, syntax-framed code & HTML/JSON previews, rich cards, inline HITL approvals, Turn Queue, mid-run `Steer now` (`Shift+Enter`), zero-copy **Fork** & **Rewind**, co-editing **Canvas**, and 350 ms speculative prewarming.
- **Voice & Video Studio** — LiveKit WebRTC with direct WebSocket fallback, camera and screen share, captions, interruption and saved recordings. The [Three.js scene](components/lumi/field.ts) follows call state without collecting audio. It loads on demand, pauses offscreen, respects reduced motion and falls back to CSS when WebGL 2 is unavailable.
- **Cloud Computer & Edge** — Full-stage isolated cloud desktop viewport (noVNC live takeover, wake/pause controls) paired with local workstation management (`lamp-edge`).
- **Agent Hub & Evolution Lab** — Browse/install companions and specialists, author versioned blueprints, mount official `sys.*` specialists, configure MCP/A2A endpoints and declarative extensions, and inspect Bounded RSI 2.0 candidate diffs, Pareto scores, and canary rollouts.
- **Mission Control** — Live fleet KPI strip, Action Required HITL inbox, active/recent run monitors, and recursive OpenTelemetry cost & latency waterfalls.
- **Memory Studio, Connections, Automations & Pulse, and Settings** — Edit memory, manage integrations, schedule agent work, and administer your workspace from the sidebar or Command Palette.
- **Evaluations (`/eval`)** — Benchmark leaderboard, variant comparison diffs, and case-level failure trace inspector.
- **Global Navigation** — Press `⌘K` / `Ctrl+K` anywhere to open the Command Palette, or toggle Dark / Light themes from the sidebar footer.

---

## Browser E2E Verification

Use desktop Chrome with the Playwright version in the lockfile. Override the installed package with `LAMP_UI_PLAYWRIGHT` if necessary. Set `LAMP_WORKBENCH_TEST_URL` to a disposable local workbench. The PWA check needs a production build.

```sh
node tests/lumi-browser.cjs
node tests/pwa-browser.cjs
node tests/interactive-browser.cjs
node --experimental-strip-types --test tests/calendar-prep.mjs
node tests/calendar-prep-browser.cjs
node tests/inbox-entry-browser.cjs
node --experimental-strip-types --test tests/inbox-metrics.mjs
node tests/inbox-activity-browser.cjs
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

For the following two suites, run a disposable memory-mode `lampd` with the local passwordless fixture and a workbench on a loopback address. Each suite signs in with a fresh handle. With the workbench proxy already pointing to the test backend, omit the two BFF overrides.

```sh
export LAMP_WORKBENCH_TEST_URL=http://127.0.0.1:3000
export LAMP_MEMORY_BFF_URL=http://127.0.0.1:8080
export LAMP_AUTOMATIONS_BFF_URL=http://127.0.0.1:8080
node tests/memory-live-browser.cjs
node tests/automations-live-browser.cjs
```

The memory suite checks profile scope, search, local calendar days across a daylight-saving change, superseded facts and deletion. It also follows a saved fact to the matching loopback reply and verifies that forgetting it from a second tab disables the link. The automation suite saves a temporary configuration through the live BFF. A separate browser fixture checks the Google snapshot form, including over-scoped, revoked and denied accounts. It never contacts Google or schedules a real task.

For the calendar preparation test, run `npm run build` first. It serves the built page inside Playwright, so it needs no running server or Google account. The test covers permission selection, schedule changes, paused connections and the difference between accepting a proposal and verifying a calendar block.

The inbox entry and activity tests use the same built page. They check cross-conversation approvals, account changes, incomplete reads and the 30-day report. Pass `--built-page` to `interactive-browser.cjs` or `automations-live-browser.cjs` to use the local build without starting Next. The automation suite still requires `LAMP_AUTOMATIONS_BFF_URL`.

Run `node tests/automations-live-browser.cjs --built-page --metrics` against a disposable local BFF to check that anonymous reads fail and a new personal workspace has no measured rates.

### Calendar approval through the live services

With Docker, Go, Python 3, Node.js and Chrome installed, run these commands from the repository root.

```sh
(cd web && npm ci && npm run build)
LAMP_TEST_CALENDAR_BROWSER=1 python3 deploy/tests/golden_services.py -- \
  go test -race -count=1 -v -run '^TestCalendarPrepBrowser$' ./gateway
```

The browser signs into an isolated workspace through Next.js, the BFF and Gateway. It grants a private companion read-only access for scheduled checks and a separate connection for approved writes. After the first scan, a meeting shifts 20 minutes earlier. The next scan proposes a private 15-minute block.

The test checks that the calendar receives exactly one write after approval, that the inbox waits for readback, and that the 30-day report agrees with the saved receipt. A local fixture handles Google consent, tokens and events. No Google account or model key is required.
