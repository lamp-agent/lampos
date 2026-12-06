# lamp workbench

Open **Agent Hub → Plugins** to check the current registry, filter by slot and inspect health, configuration schemas and middleware restrictions. **Refresh** requests fresh health checks. An `installed` status identifies a registered runtime binding. A remote service may still be unavailable.

On an active Agent you created, choose **This agent → Install extension** and paste a YAML or JSON manifest. Installing the same package ID replaces the entire package, including any omitted contributions. Switching scope discards unsubmitted drafts. **Platform** is read-only. Application operators manage packages through the authenticated server API and keep application keys out of the browser. See [Plugin development](../docs/PLUGIN_DEVELOPMENT.md).

With a production build, run `node tests/plugins-browser.cjs --start-web` to check the inspector using browser fixtures, including denied access, malformed responses and mobile layout. Add `--live` with the local loopback daemon running to create a new private Agent and install, inspect and remove both manifest formats through the BFF.

Open **Agent Hub** in the session dock to inspect agents, their tools, exact skill digests, memory and sandbox access. Install a specialist, open a task or create a public or private blueprint. Editing a blueprint updates its current revision. The dock shows each specialist task with its agent identity. Run `node tests/agent-hub-browser.cjs` against the local loopback fixture to exercise the hub and specialist message routing in Chrome.

When creating or editing a blueprint, use **Mount Official Platform Specialists** to add a `sys.*` agent to its `handoff_agent_ids`. Each switch changes the draft. Save the blueprint to publish it. **Stable** follows the promoted version and **Pin vN** keeps that version. An existing pin stays in place when a new version is promoted. The card reads the authorized catalog from `GET /bff/v1/specialists`. **Offline reference** identifies an offline reference benchmark. **Candidate evaluation** identifies a measured candidate. A version without a matching measurement displays **No benchmark**. Custom handoff IDs remain editable under **Skills and execution settings**.

Run `node tests/specialists-browser.cjs` against a local workbench for Chrome coverage of creation, pinning, editing, a denied catalog refresh and mobile layout. Add `--live` with a local development lampd and BFF running to create a disposable agent and verify its mounts after publication.

In **Agent Hub**, open **Connect** on an Agent you own. MCP and A2A are separate opt-ins. Copy an IDE template with its token placeholder or inspect the A2A Agent Card. Configure `LAMP_INTEROP_PUBLIC_ORIGIN` on the gateway if the web and gateway origins differ. With the production workbench and loopback lampd running, use `node tests/interop-browser.cjs` for UI fixtures and `node tests/interop-browser.cjs --live` for real BFF policy and card requests. [Protocol guide](../docs/adr/0024-outbound-mcp-streamablehttp-and-a2a-interop.md)

Open **Evolution Lab** for an Agent you created. Enable **Skills** in the evolution policy to admit eligible demonstrations. **Crystallized Browser Workflows** lists the target domains, digest, lifecycle and fast-path rate. An unobserved workflow has no rate. A measured 0% means all recorded attempts fell back to interactive control. Run `node tests/evolution-browser.cjs` against the authenticated loopback workbench to check the panel with fixture campaigns. [Browser deployment and recovery](../docs/adr/0023-gui-trace-crystallization-and-dom-drift-self-healing.md)

Open **Evaluations** in the workspace dock or visit `/eval` to inspect saved benchmark runs. Pick a suite or load older runs in the history panel. The leaderboard ranks variants with full grading coverage across the loaded runs that share a suite, dataset fingerprint and trial count. A run comparison shows changes only when both variants scored the same cases. Token averages and latency deltas also require measurements from the same trials. Partial measurements show how many trials contributed. Open **Failure evidence** for the trial error, grader evidence, output and recorded trace.

The Next.js workbench opens a personal Lumi session, sends messages and image attachments, and reconnects to each session's event stream. The task dock opens delegated or manually created sessions and shows their current run. The computer drawer can wake or pause the personal sandbox and opens an authenticated noVNC takeover lease. The primary session offers one-click voice and video calls.

From this directory, use Node 22 or later.

```sh
npm ci
npm run dev
```

Open http://127.0.0.1:3000 with the development `lampd` running on http://127.0.0.1:8080. It mounts the C-end application at `/bff/v1`. In split deployments set `LAMP_APP_URL` to the standalone `lamp-app` origin before starting development or building Next, for example `http://127.0.0.1:8084`. Route `/bff/v1` to that service with unbuffered SSE and WebSocket upgrades. Signed artifact downloads require an object storage endpoint reachable by the browser.

For a shared deployment, disable local device/handle fixture authentication at the gateway, configure the cluster's passwordless bootstrap tickets and serve the public origin over HTTPS. Build with `npm run typecheck` and `npm run build`. To expose the production listener behind the configured ingress, run `npx next start --hostname 0.0.0.0`.

Access and rotating refresh tokens are stored for the current browser tab. Device sign-in uses a browser-generated local identifier. “Sign out” clears the tab's tokens. Image uploads accept up to four JPEG, PNG, GIF or WebP files of 4 MiB each.

The workspace reads session history and the BFF's compacted `/snapshot` in pages, then opens `/stream` with both `after_seq` and `Last-Event-ID`. The workbench preserves the order of text, public thinking summaries, tool receipts and card placeholders as enrichment completes. Artifact cards request a scoped, short-lived access URL on display. PDF previews accept up to 32 MiB and text previews show the first 32 KiB. Configure GET CORS for the workbench origin when serving these files through an external CDN or S3. The download link opens the full file. Fenced code supports copying, and HTML and JSON blocks also offer a preview.

After a 350 ms typing pause, the composer sends the current draft to the authenticated session's `/prewarm` endpoint. The hint can prepare context and wake an authorized computer. It creates no turn, history entry or token charge. Empty drafts, incomplete IME input, drafts over 8192 UTF-8 bytes and drafts with **Disable computer** checked stay out of this path. Editing, leaving the field or submitting cancels pending work. Run `node tests/prewarm-browser.cjs` to check the timing and cancellation behavior in Chrome.

When the agent is working, press Enter to queue another turn or Shift+Enter or Cmd+Enter to steer it before its next model step. The queue supports editing, reordering, deleting and promotion. Stop preserves queued turns by default and offers a checkbox to clear them. The conversation shows expired steering instructions when a run ends before applying them.

Questions and approval cards reload from the current run. Select the requested options or supply a freeform answer. Tool approval offers the decisions authorized for that interaction, including edited JSON arguments or rejection with feedback. Some interrupted external actions require reconciliation and permit only rejection with feedback. A takeover discards the interrupted model draft and replays committed tool receipts. Use `node tests/interactive-browser.cjs` to exercise the full browser interaction protocol with a deterministic BFF fixture.

Desktop takeover requires configured Hands and a desktop-capable host. The returned ticket is sent in the WebSocket subprotocol. Closing the drawer releases its lease.

If the proxy changes the upstream host, configure Gateway's `LAMP_WORKBENCH_ORIGIN` with the exact public browser origin, including the port when applicable. Enable WebSocket upgrades on the same public `/bff/v1` route.

Calls prefer LiveKit WebRTC when the gateway provides room credentials and fall back to the direct media WebSocket if WebRTC startup fails. Both transports require HTTPS or localhost for microphone, camera and screen permissions. The call header's history setting selects the workspace default, shared chat history or an isolated call. The camera and screen controls switch visual sources during the same audio connection. WebRTC publishes the active video track. The WebSocket samples it at up to one JPEG per second, with a 768-pixel long-edge limit and suppression of unchanged frames.

With the offline loopback gateway and workbench running locally, `node tests/call-browser.cjs` exercises Chrome test audio and video devices. Supply a local Playwright installation via `LAMP_UI_PLAYWRIGHT` and set `LAMP_WORKBENCH_TEST_URL` if the workbench uses a custom port. The test exercises 44.1 kHz AudioWorklet input, 48 kHz fallback capture, playback acknowledgement, camera and screen switching, both call history modes and WebSocket fallback when LiveKit is unreachable.

## Mission Control and session history

Open **Mission Control** in the session dock to review pending decisions across the current user's runs. The fleet uses one owner-scoped stream for the displayed page. Select **Open session** to navigate to the conversation.

Select **执行树与成本** on an active or recent run, or in the conversation's **Specialists** panel. The dialog reads the selected subtree through `GET /bff/v1/runs/{run_id}/trace-tree` and refreshes every four seconds while visible and active. Each bar starts after the preceding nodes' direct costs. The darker segment in light mode represents the node's own spend, and the rest represents descendants. Expand a row for input, cached input, output, tools, verification and available barrier timings. Cached input is part of input. Amounts exclude unpriced calls, whose count appears separately.

Committed conversation turns offer **Fork from here** and **Rewind to here**. The branch selector follows the conversation's lineage. A fork can copy a recorded cloud checkpoint into an isolated branch workspace. Rewind can restore the conversation, its files, or both. The preview lists the changes recorded at the selected checkpoint. The safety checkpoint captures subsequent local changes at restore time. **Redo** reopens retained conversation history. **Last timeline operation** reopens an operation receipt in this browser tab, including the option to restore pre-rewind files after a completed file restore.

A paired-device restore needs the original workspace and local confirmation through `lamp-edge restore`. Run the displayed command to inspect its local file plan. Repeat the command with the displayed --approve-sha256 digest to authorize those changes, then select **Check status**. If that device is permanently unavailable after saving the safety checkpoint, detach the original mount or revoke the device in **Local devices**. Reopen the receipt, check its status, and acknowledge the unknown disk state before choosing **Abandon restore**. The server releases the session at its current conversation head. For interrupted cloud operations, check status and select **Resume operation** to retry the recorded request with its original ID.

For an unrecoverable cloud clone or restore, reopen its receipt and review **Abandon clone** or **Abandon restore**. The computer host must durably stop further writes from that operation. If the host reports that it already completed the work, the workbench opens the completed branch or displays the completed restore. A confirmed stop archives an incomplete cloned branch. A stopped restore keeps the conversation head and pre-rewind safety checkpoint, and its files may contain partial changes. Inspect the workspace or use **Undo file restore** to recover the safety checkpoint. If the host is unavailable, check status and retry. An administrator can bring the original host or its storage back online.

`node tests/timeline-browser.cjs` checks inbox actions, execution tree refresh, cost allocation, authorization changes, pagination, branch navigation, recovery and edge confirmation with a deterministic BFF. `node tests/timeline-live-browser.cjs` runs against the real loopback gateway and BFF. It creates an isolated local user, exchanges two messages, forks their conversation, verifies rewind and redo, and opens a recent execution tree. Both use the browser configuration described above.

## Canvas and media

Open a canvas card to edit alongside its conversation. Select whole or partial lines of saved source and enter an instruction to ask the agent about those lines. The message includes the exact lines and base revision. If another writer saves while you are editing, your draft stays open. Compare it with the latest revision before choosing which changes to keep. History compares adjacent visible revisions, including in a fork. Restoring an older revision creates a new one.

Markdown and code render locally. HTML uses an isolated frame. SVG and Mermaid diagrams render as static images. Generated images open in a full-size viewer. Video and audio have native playback controls. For audio up to five minutes and 4 MiB, the player can derive a seekable waveform when the browser can decode the recording and access its bytes.

`node tests/canvas-browser.cjs` exercises the workbench in Chromium, including concurrent changes, selection, preview isolation and media. To test across the real local BFF, gateway, runtime and store, build `lampd`, set `LAMP_UI_LAMPD` to its absolute path and run `node tests/canvas-live-browser.cjs` with the production workbench running. The script starts its own temporary daemon on the workbench's configured upstream port (default 8080, override with `LAMP_UI_LAMPD_PORT`) and a deterministic HTTP model on loopback. The daemon port must be available.
