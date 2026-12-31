// Exercise the production UI in Chrome with a deterministic BFF transport.
const assert = require("node:assert/strict");
const { EventEmitter } = require("node:events");
const { chromium } = require(process.env.LAMP_UI_PLAYWRIGHT || "playwright");

const sid = "primary-one";
const path = "/sessions/" + sid;
const reportID = "01234567-89ab-8abc-8abc-0123456789ab";
const liveOrigin = "http://" + "a".repeat(52) + ".preview.localhost:8080";
const fingerprint = "70".repeat(32);
const session = { id: sid, agent_id: "dot-default", agent_version: 1, dot_id: "dot", kind: "PRIMARY_DOT", status: "ACTIVE" };
const def = { agent_id: session.agent_id, latest_version: 1, archetype: "COMPANION", status: "ACTIVE" };
const answer = { kind: "ask_user", interaction_id: "question", call_id: "ask", question: "Which reports should I open?",
  options: [{ id: "a", label: "Alpha" }, { id: "b", label: "Beta" }], allow_multiple: true, allow_freeform: true };
const approval = { kind: "hitl_required", tool_name: "publish_report", call_id: "publish", proposed_args: { count: 1 },
  risk_reason: "external_mutation", allowed_decisions: ["APPROVE", "MODIFY_AND_APPROVE", "REJECT"] };
const png = Buffer.from("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jRZkAAAAASUVORK5CYII=", "base64");
const video = Buffer.from("GkXfo59ChoEBQveBAULygQRC84EIQoKEd2VibUKHgQJChYECGFOAZwEAAAAAAAG7EU2bdLpNu4tTq4QVSalmU6yBoU27i1OrhBZUrmtTrIHGTbuMU6uEElTDZ1OsggEMTbuMU6uEHFO7a1OsggGl7AEAAAAAAABZAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAVSalmoCrXsYMPQkBNgIRMYXZmV0GETGF2ZkSJiECPQAAAAAAAFlSua8GuAQAAAAAAADjXgQFzxYgAAAAAAAAAAZyBACK1nIN1bmSIgQCGhVZfVlA5g4EBI+ODhB3NZQDgibCBELqBEJqBAhJUw2fVc3PSY8CLY8WIAAAAAAAAAAFnyJxFo4dFTkNPREVSRIePTGF2YyBsaWJ2cHgtdnA5Z8iiRaOIRFVSQVRJT05Eh5QwMDowMDowMS4wMDAwMDAwMDAAAB9DtnW654EAo6CBAACAgkmDQgAA8AD2ADgkHBhKAAAwYAAAEL///RZwAKOTgQH0AIYAQJKcAFAAAAMgAABCQBxTu2uRu4+zgQC3iveBAfGCAWbwgQM=", "base64");
function samplePDF() {
  let pdf = "%PDF-1.4\n";
  const offsets = [0];
  for (const object of ["<< /Type /Catalog /Pages 2 0 R >>", "<< /Type /Pages /Kids [3 0 R] /Count 1 >>", "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 100 100] >>"]) {
    offsets.push(pdf.length); pdf += (offsets.length - 1) + " 0 obj\n" + object + "\nendobj\n";
  }
  const start = pdf.length;
  pdf += "xref\n0 4\n0000000000 65535 f \n" + offsets.slice(1).map(n => String(n).padStart(10, "0") + " 00000 n \n").join("");
  return Buffer.from(pdf + "trailer\n<< /Size 4 /Root 1 0 R >>\nstartxref\n" + start + "\n%%EOF\n");
}

async function installFixture(page) {
  const log = [], journal = [], history = [], queue = [], errors = [], streams = [];
  const inbox = [];
  const changed = new EventEmitter();
  const localMount = { mount_id: "mount-one", device_id: "device-one", alias: "lamp-repo", root_path_display: "lamp-repo", exec_policy: "READ_ONLY", status: "ACTIVE", online: true };
  const localDevice = { device_id: "device-one", device_name: "Development laptop", os_arch: "darwin/arm64", status: "ACTIVE", online: true,
    mounts: [localMount, { ...localMount, alias: "Editor", mount_id: "editor", exec_policy: "LOCAL_OPT_IN",
      capabilities: { read: true, write: true, exec: true, preview_ports: [3000, 5173] } },
      { ...localMount, alias: "Restricted", mount_id: "unsupported", exec_policy: "FULL_AUTO" }] };
  const edgeDevices = [{ ...localDevice, device_id: "offline", device_name: "Offline desktop", status: "ACTIVE", online: false,
    mounts: [{ ...localMount, device_id: "offline", mount_id: "offline-mount", alias: "Offline workspace", online: false }] }];
  let edgeTarget = {};
  const run = { id: "run-1", status: "RUNNING", session_id: sid, checkpoint_step: 0, lease_epoch: 1 };
  let next = 0;
  function emit(type, data, runID = run.id) {
    journal.push({ seq_no: journal.length + 1, type: "ui." + type, run_id: runID, session_id: sid, data });
    changed.emit("events");
  }
  function status(s, interaction) {
    run.status = s; run.interaction = interaction;
    emit("run.status", { status: s });
    if (interaction) {
      const { proposed_args, ...event } = interaction;
      emit("interaction." + interaction.kind, event);
    }
  }
  async function handle(route) {
    const request = route.request();
    const url = new URL(request.url());
    const p = url.pathname.slice("/bff/v1".length), method = request.method();
    const json = (body, code = 200) => route.fulfill({ json: body, status: code });
    if (p === "/auth/passwordless") return json({ access_token: "fixture", refresh_token: "fixture-refresh" });
    if (p === "/auth/oidc/providers") return json({ providers: [] });
    if (p === "/media/image.png") return route.fulfill({ contentType: "image/png", body: png });
    if (p === "/media/report.pdf") return route.fulfill({ contentType: "application/pdf", body: samplePDF() });
    if (p === "/media/rows.csv") return route.fulfill({ contentType: "text/csv", body: "name,value\nAlpha,2" });
    if (p === "/media/specialist.txt") return route.fulfill({ contentType: "text/plain", body: "Complete specialist evidence\n" + "source\n".repeat(600) });
    if (p === "/media/clip.webm") return route.fulfill({ contentType: "video/webm", body: video });
    assert.equal(request.headers().authorization, "Bearer fixture");
    if (p === "/system/Capabilities") return json({ available: [] });
    if (p === "/inbox") {
      assert.equal(method, "GET");
      return json({ items: inbox.filter(item => item.status === url.searchParams.get("status")) });
    }
    if (p.startsWith("/inbox/")) {
      const [, , id, decision] = p.split("/");
      const item = inbox.find(row => row.item_id === id);
      assert.equal(method, "POST");
      if (decision === "approve") {
        assert.equal(item.status, "PENDING_APPROVAL");
        assert(request.headers()["idempotency-key"]);
        assert.deepEqual(request.postDataJSON(), { expected_action_hash: item.action_hash });
        item.status = "APPROVED";
        item.approval_run_id = "foreground";
      } else {
        assert.equal(decision, "dismiss");
        item.status = "DISMISSED";
      }
      log.push({ p, method });
      return json({ item, session_id: item.session_id, execution_run_id: item.approval_run_id }, decision === "approve" ? 202 : 200);
    }
    if (p === "/edge/pair/lookup" || p === "/edge/pair/approve") {
      const body = request.postDataJSON();
      assert.equal(method, "POST"); log.push({ p, body });
      if (body.user_code !== "WORK-1234") return json({ code: "pairing_code_unavailable" }, 404);
      if (p.endsWith("/lookup")) return json({ device_name: localDevice.device_name, os_arch: localDevice.os_arch, key_fingerprint: fingerprint, expires_at: new Date(Date.now() + 180000).toISOString() });
      assert.equal(body.key_fingerprint, fingerprint);
      edgeDevices.push(localDevice); return route.fulfill({ status: 204 });
    }
    if (p === "/edge/devices") return json({ items: edgeDevices });
    if (p === "/edge/devices/device-one" && method === "DELETE") {
      log.push({ p, method }); localDevice.status = "REVOKED"; localDevice.online = false; edgeTarget = {};
      return route.fulfill({ status: 204 });
    }
    if (p === path + "/edge-mount") {
      if (method === "GET") return json(edgeTarget);
      if (method === "DELETE") edgeTarget = {};
      else {
        assert.equal(method, "PUT"); edgeTarget = request.postDataJSON();
        assert.deepEqual(edgeTarget, { target_edge_device_id: localDevice.device_id, target_mount_id: localMount.mount_id });
      }
      log.push({ p, method }); return route.fulfill({ status: 204 });
    }
    if (p === path + "/runs/run-1/previews/83/open") {
      assert.equal(method, "POST");
      const first = !log.some(x => x.p === p);
      log.push({ p, method });
      return json({ url: first ? "https://foreign.invalid/" : liveOrigin + "/", expires_at: new Date(Date.now() + 300000).toISOString() });
    }
    if (p === "/me") return json({ user: { id: "reader", tenant_id: "org" }, dot: { id: "dot" }, primary_session: session });
    if (p === "/agents") return json([def]);
    if (p === "/me/agents" || p === "/subsessions") return json([]);
    if (p === "/agents/dot-default") return json({ definition: def, version: { agent_id: def.agent_id, version: 1, sandbox_policy: "CLIENT_EDGE", tool_policy: { allowed_tools: ["edge_write_file", "edge_read_file"] } } });
    const after = Number(url.searchParams.get("after_seq"));
    if (p === path + "/im") {
      const messages = history.slice(after).map((e, i) => ({
        ...e, im_seq: after + i + 1, message_id: "lm_" + e.id, display: e.personal_pulse ? "pulse" : "text",
      }));
      return json({ session_id: sid, lineage_revision: 0, cursor: history.length, more: false, messages });
    }
    if (p === path + "/runs") return json(!url.searchParams.get("status") || url.searchParams.get("status") === run.status ? [run] : []);
    if (p === path + "/snapshot") {
      const raw = journal.slice(after, after + 8);
      const events = [];
      for (const e of raw) {
        const prev = events.at(-1);
        if (prev && prev.run_id === e.run_id && prev.type === e.type && e.type === "ui.text.delta" && prev.data.step === e.data.step) {
          events[events.length - 1] = { ...e, data: { ...e.data, text: prev.data.text + e.data.text } };
        } else events.push(e);
      }
      return json({ events, after_seq: after, cursor: after + raw.length, more: after + raw.length < journal.length });
    }
    if (p === path + "/stream") {
      assert.equal(request.headers()["last-event-id"], String(after));
      streams.push(after);
      if (journal.length <= after) await new Promise(resolve => {
        const timer = setTimeout(done, 2400);
        function done() { clearTimeout(timer); changed.off("events", done); resolve(); }
        changed.once("events", done);
      });
      const frames = journal.slice(after).map(e => "id: " + e.seq_no + "\nevent: " + e.type + "\ndata: " + JSON.stringify(e) + "\n\n");
      return route.fulfill({ contentType: "text/event-stream", body: ": ready\n\n" + frames.join("") });
    }
    if (p === path + "/queue" && method === "GET") return json(queue.map((q, i) => ({ ...q, position: i + 1 })));
    if (p.startsWith(path + "/artifacts/") && p.endsWith("/access")) {
      const routes = { cover: "image.png", pdf: "report.pdf", csv: "rows.csv", video: "clip.webm", [reportID]: "specialist.txt" };
      const file = routes[p.split("/")[4]];
      if (file === "specialist.txt") log.push({ p, method });
      assert(file); return json({ url: "/bff/v1/media/" + file, expires_at: new Date(Date.now() + 60_000).toISOString() });
    }
    const body = request.postData() ? request.postDataJSON() : {};
    log.push({ p, method, body, key: request.headers()["idempotency-key"], clear: url.searchParams.get("clear_queue") });
    if (p === path + "/messages") {
      assert.equal(body.mode, "queue");
      assert(request.headers()["idempotency-key"]);
      const q = { id: "q" + ++next, text: body.text, session_id: sid, attachment_count: 0 };
      queue.push(q); emit("queue.updated", { item_id: q.id, status: "PENDING" });
      return json({ session_id: sid, queue_id: q.id, stream_url: "/bff/v1" + path + "/stream" }, 202);
    }
    if (p === path + "/steer") {
      assert(request.headers()["idempotency-key"]);
      return json({ id: "steer-first", session_id: sid, run_id: run.id, status: "PENDING" });
    }
    if (p.startsWith(path + "/queue/")) {
      const id = p.split("/")[4], index = queue.findIndex(q => q.id === id);
      assert(index >= 0);
      if (method === "PATCH") {
        if (body.text) queue[index].text = body.text;
        if (body.position) queue.splice(body.position - 1, 0, queue.splice(index, 1)[0]);
      } else queue.splice(index, 1);
      emit("queue.updated", { item_id: id });
      return method === "DELETE" ? route.fulfill({ status: 204 }) : json({ id });
    }
    if (p === "/runs/" + run.id + "/respond" || p === "/runs/" + run.id + "/hitl") {
      assert.equal(body.interaction_id, run.interaction.interaction_id);
      assert.equal(body.call_id, run.interaction.call_id);
      if (body.decision) {
        assert(run.interaction.allowed_decisions.includes(body.decision));
        emit("interaction.resolved", { interaction_id: body.interaction_id, call_id: body.call_id, decision: body.decision });
      }
      status("RUNNING"); return json(run);
    }
    if (p === "/runs/" + run.id + "/cancel") {
      if (url.searchParams.get("clear_queue") === "true") queue.splice(0);
      emit("steer.expired", { id: "steer-first", text: "Use the index" });
      status("CANCELED"); return json(run);
    }
    throw new Error("Unexpected BFF request " + method + " " + p);
  }
  await page.route("**/bff/v1/**", async route => {
    try { await handle(route); }
    catch (err) {
      if (route.request().failure() || page.isClosed() || /already handled|Target.*closed/.test(err.message)) return;
      errors.push(err.message); await route.abort().catch(() => {});
    }
  });
  return { emit, status, run, history, journal, log, errors, streams, inbox };
}

async function checkRecovery(page, ui, button) {
  const strip = page.locator(".run-strip");
  const card = page.getByRole("region", { name: "Approval requested" });
  const retry = button("Approve retry");
  const checked = page.getByRole("checkbox", { name: /I checked the destination/ });
  const review = { ...approval, interaction_id: "retry-one", risk_reason: "uncertain_side_effect_recovery" };
  Object.assign(ui.run, { id: "interrupted", crash_takeover_count: 1, checkpoint_step: 3, lease_epoch: 2 });
  ui.status("RUNNING");
  await strip.filter({ hasText: "Running after recovery · Step 4" }).waitFor();
  ui.emit("run.resuming", { lease_epoch: 2 });
  await strip.filter({ hasText: "Resuming · Step 4" }).waitFor();
  ui.status("WAITING_APPROVAL", { ...review, interaction_id: "no-grant", allowed_decisions: undefined });
  await card.getByText(/No decisions available/).waitFor();
  assert.equal(await card.getByRole("button").count(), 0);
  ui.status("WAITING_APPROVAL", review);
  await strip.filter({ hasText: "Check external action" }).waitFor();
  await card.getByRole("alert").filter({ hasText: /previous attempt may have worked/ }).waitFor();
  await retry.waitFor();
  assert(await retry.isDisabled());
  await checked.focus(); await checked.press("Space");
  assert(await retry.isEnabled());
  await page.reload({ waitUntil: "domcontentloaded" });
  await retry.waitFor();
  assert(await retry.isDisabled());
  await checked.check(); await button("Edit arguments").click();
  assert(await button("Retry with changes").isDisabled());
  await checked.check();
  await page.getByLabel("Modified arguments").fill('{"count":2}');
  assert(await button("Retry with changes").isDisabled());
  await checked.check();
  ui.status("WAITING_APPROVAL", { ...review, interaction_id: "retry-two" });
  await retry.waitFor();
  assert(await retry.isDisabled());
  await checked.check();
  ui.status("WAITING_APPROVAL", { ...review, interaction_id: "retry-two", allowed_decisions: ["APPROVE", "REJECT"] });
  await button("Edit arguments").waitFor({ state: "detached" });
  assert(await retry.isDisabled());
  assert.equal(await button("Edit arguments").count(), 0);
  await page.setViewportSize({ width: 375, height: 740 });
  assert(await card.evaluate(el => el.scrollWidth <= el.clientWidth + 1));
  await checked.check(); await retry.press("Enter");
  await card.waitFor({ state: "detached" });
  await strip.filter({ hasText: "Retry approved" }).waitFor();
  assert.doesNotMatch(await strip.innerText(), /Completed|Run finished/);
  assert.deepEqual(ui.log.filter(r => r.p === "/runs/interrupted/hitl").map(r => r.body),
    [{ interaction_id: "retry-two", call_id: review.call_id, decision: "APPROVE" }]);
  ui.status("COMPLETED");
  await strip.filter({ hasText: "Run finished" }).waitFor();
  await page.reload({ waitUntil: "domcontentloaded" });
  await strip.filter({ hasText: "Retry approved · Check the result in the destination app." }).waitFor();
  assert.match(await strip.innerText(), /Run finished/);
  assert.equal(await button("Stop run").count(), 0);
  Object.assign(ui.run, { id: "stop-review", crash_takeover_count: 0, lease_epoch: 1 });
  ui.status("WAITING_APPROVAL", { ...review, interaction_id: "stop", risk_reason: "uncertain_effect_requires_reconciliation" });
  await card.getByText(/This action can’t be retried/).waitFor();
  assert.equal(await retry.count() + await button("Approve").count() + await button("Edit arguments").count(), 0);
  await button("Stop run").click();
  await strip.filter({ hasText: "Canceled" }).waitFor();
  assert.match(await strip.innerText(), /Check the result/);
  assert.doesNotMatch(await strip.innerText(), /Retry approved/);
  assert.equal(ui.log.filter(r => r.p === "/runs/stop-review/hitl").length, 0);
  await page.setViewportSize({ width: 1360, height: 900 });
}

async function main() {
  const origin = new URL(process.env.LAMP_WORKBENCH_TEST_URL || "http://127.0.0.1:3000");
  assert(["localhost", "127.0.0.1", "[::1]"].includes(origin.hostname), "Use a local workbench");
  const browser = await chromium.launch(process.env.LAMP_UI_BROWSER_EXECUTABLE ? { executablePath: process.env.LAMP_UI_BROWSER_EXECUTABLE } : { channel: process.env.LAMP_UI_BROWSER_CHANNEL || "chrome" });
  const page = await browser.newPage({ viewport: { width: 1360, height: 900 }, permissions: ["clipboard-read", "clipboard-write"] });
  if (process.argv.includes("--built-page")) await require("./built-workbench.cjs")(page, origin.origin);
  const ui = await installFixture(page);
  page.setDefaultTimeout(8000);
  const errors = [], direct = [];
  page.on("pageerror", e => errors.push(e.message));
  page.on("request", req => { if (new URL(req.url()).pathname.startsWith("/v1/")) direct.push(req.url()); });
  const button = name => page.getByRole("button", { name, exact: true });
  const input = page.getByRole("textbox", { name: "Message", exact: true });
  const queued = page.getByRole("region", { name: "Queued prompts" });
  const row = t => queued.getByRole("listitem").filter({ hasText: t });
  const text = t => page.getByText(t, { exact: true });
  async function submit(t, key = "Enter") { await input.fill(t); await input.press(key); await page.waitForFunction(() => document.querySelector('textarea[aria-label="Message"]').value === ""); }
  try {
    await page.goto(origin.href);
    const wordmark = page.locator(".brand strong");
    await wordmark.waitFor();
    assert.equal(await wordmark.innerText(), "LampOS");
    assert.equal(await page.title(), "LampOS — Personal Agent OS");
    await page.locator(".lumi-field:not([data-motion=loading])").waitFor();
    if (await button("Pause Lumi animation").count()) {
      await button("Pause Lumi animation").click();
      await page.locator(".lumi-field[data-motion=paused]").waitFor();
      await button("Play Lumi animation").click();
    }
    await page.getByLabel("Workspace handle").fill("reader"); await button("Enter workspace").click();
    await button("Queue next").waitFor();
    await button("Local devices").click();
    const edge = page.getByRole("dialog", { name: "Local devices" });
    await edge.getByText("Offline desktop", { exact: true }).waitFor();
    assert.equal(await button("Attach Offline workspace").isEnabled(), false);
    await edge.getByRole("textbox", { name: /Pairing code/ }).fill("EXPIRED");
    await button("Look up device").click();
    await text("pairing_code_unavailable").waitFor();
    assert.equal(await button("Approve pairing").count(), 0);
    await edge.getByRole("textbox", { name: /Pairing code/ }).fill("WORK-1234");
    await button("Look up device").click(); await edge.getByText(fingerprint).waitFor();
    assert.equal(ui.log.filter(r => r.p.endsWith("/approve")).length, 0);
    await button("Cancel pairing").click(); assert.equal(await button("Approve pairing").count(), 0);
    await edge.getByRole("textbox", { name: /Pairing code/ }).fill("WORK-1234");
    await button("Look up device").click(); await button("Approve pairing").click();
    await edge.getByText("Device paired.", { exact: true }).waitFor();
    assert.equal(await button("Attach Restricted").isEnabled(), false);
    assert.equal(await button("Attach Editor").isEnabled(), true);
    await edge.getByText("Read files · Write and delete files · Approved commands · Preview ports 3000, 5173", { exact: true }).waitFor();
    await button("Attach lamp-repo").click(); await button("Detach").waitFor();
    await button("Close local devices").click(); await button("Local devices").click();
    await button("Detach").click(); await text("No workspace attached").waitFor();
    const laptop = edge.getByRole("article").filter({ hasText: "Development laptop" });
    await laptop.getByRole("button", { name: "Revoke device" }).click();
    await button("Keep access").click(); assert.equal(ui.log.filter(r => r.p === "/edge/devices/device-one").length, 0);
    await laptop.getByRole("button", { name: "Revoke device" }).click();
    await button("Confirm revocation").click(); await laptop.getByText("Revoked", { exact: true }).waitFor();
    assert.equal(await button("Attach lamp-repo").isEnabled(), false);
    await button("Close local devices").click();
    const item = { item_id: "user-research", position: 0, title: "Read field notes", status: "in_progress", required: true };
    const plan = { revision: 1, goal: "Publish the study", items: [item] };
    ui.emit("plan.updated", plan);
    await text("0 of 1 complete").waitFor();
    ui.emit("plan.updated", { ...plan, revision: 2, items: [{ ...item, status: "completed", outcome_note: "Evidence collected" }] });
    ui.emit("plan.updated", plan); // A stale snapshot cannot overwrite newer progress.
    await text("1 of 1 complete").waitFor();
    await text("Evidence collected").waitFor();
    ui.emit("workspace.checkpoint",{checkpoint_id:"checkpoint-1",files_changed_count:2,lines_added:8,lines_deleted:1});
    await text("2 files changed · +8 / −1").waitFor();
    const swarm = { swarm_group_id: "group-one", join_policy: "QUORUM", quorum_count: 1, status: "RUNNING",
      members: [{ task_key: "Compare sources", target_agent_id: "analyst", status: "QUEUED", max_token_budget: 1200 }] };
    ui.emit("swarm.updated", swarm);
    await page.getByRole("tab", { name: "Specialists" }).click();
    await text("Compare sources").waitFor();
    ui.emit("swarm.updated", { ...swarm, status: "COMPLETED", members: [{ ...swarm.members[0], status: "COMPLETED",
      child_session_id: "independent-child", summary_text: "Sources agree", detail_artifact_uri: "artifact://" + reportID }] });
    await text("Sources agree").waitFor();
    assert.equal(await text("Compare sources").count(), 1);
    await button("View full report").click();
    await button("Preview text").click();
    await page.getByLabel("File preview").filter({ hasText: "Complete specialist evidence" }).waitFor();
    assert(ui.log.some(r => r.p === path + "/artifacts/" + reportID + "/access"));
    ui.emit("preview.ready", { preview_id: "83", port: 5173, label: "Study dashboard", visibility: "PRIVATE", url: "https://foreign.invalid/" });
    await page.getByRole("tab", { name: "Live preview" }).click();
    assert.equal(await page.locator("iframe[title='Study dashboard']").count(), 0);
    await button("Open live preview").click();
    await text("The gateway returned an invalid preview address.").waitFor();
    await page.route(liveOrigin + "/**", route => {
      assert.equal(route.request().headers().authorization, undefined);
      assert.equal(route.request().headers().referer, undefined);
      return route.fulfill({ contentType: "text/html", body: "<h1>Local application</h1>" });
    });
    await button("Open live preview").click();
    const frame = page.locator("iframe[title='Study dashboard']");
    await page.frameLocator("iframe[title='Study dashboard']").getByRole("heading", { name: "Local application" }).waitFor();
    assert.equal(await frame.getAttribute("sandbox"), "allow-scripts allow-same-origin allow-forms");
    await button("Close preview").click();
    await frame.waitFor({ state: "detached" });
    await page.getByRole("tab", { name: "Plan" }).click();
    ui.emit("model.started", { step: 1 });
    ui.emit("thinking.delta", { step: 1, text: "Checking published records." });
    ui.emit("text.delta", { step: 1, text: 'Opening records.\n\n<iframe title="Model frame" src="https://foreign.invalid/"></iframe>\n\n' });
    ui.emit("slot.skeleton", { step: 1, slot_id: "first", kind: "card" });
    ui.emit("slot.skeleton", { step: 1, slot_id: "second", kind: "media" });
    ui.emit("text.delta", { step: 1, text: "The next " });
    ui.emit("text.delta", { step: 1, text: "paragraph is ready." });
    ui.emit("slot.ready", { step: 1, slot_id: "second", component_type: "image", props: { title: "Cover", caption: "Report cover",
      artifact_id: "cover", mime_type: "image/png", size_bytes: png.length, access_path: "/bff/v1" + path + "/artifacts/cover/access" } });
    await text("The next paragraph is ready.").waitFor();
    assert.equal(await page.locator("iframe[title='Model frame']").count(), 0);
    await page.getByRole("status", { name: "Loading card" }).waitFor();
    await page.waitForFunction(() => document.querySelector('img[alt="Report cover"]')?.naturalWidth > 0);
    ui.emit("slot.ready", { step: 1, slot_id: "first", component_type: "business", props: { title: "Index card", description: "Table of contents", fields: [{ label: "Pages", value: "12" }] } });
    ui.emit("text.delta", { step: 1, text: "\n\n```html\n<p>Preview me</p>\n<lamp-card type=\"entity-detail\" ref=\"literal\"/>\n```" });
    ui.emit("tool.completed", { step: 1, call_id: "declined", tool_name: "publish_report", result: { status: "REJECTED" } });
    await text("Index card").waitFor();
    assert(await text("Index card").evaluate(n => Boolean(n.compareDocumentPosition(document.querySelector('img[alt="Report cover"]')) & Node.DOCUMENT_POSITION_FOLLOWING)));
    await page.getByText("Thinking summary").click(); await text("Checking published records.").waitFor();
    await text("publish_report · Rejected").waitFor();
    await button("Copy").click(); assert((await page.evaluate(() => navigator.clipboard.readText())).includes('<lamp-card type="entity-detail"'));
    await button("Preview").click(); await page.frameLocator("iframe[title='Code preview']").getByText("Preview me").waitFor();
    assert.equal(await page.locator(".history .rich-card").count(), 1);
    for (const [id, type, mime] of [["pdf", "pdf", "application/pdf"], ["csv", "file", "text/csv"], ["video", "video", "video/webm"]]) {
      ui.emit("slot.skeleton", { step: 1, slot_id: id, kind: "file" });
      ui.emit("slot.ready", { step: 1, slot_id: id, component_type: type, props: { title: id, artifact_id: id, mime_type: mime,
        access_path: "/bff/v1" + path + "/artifacts/" + id + "/access" } });
    }
    await button("Preview PDF").click();
    await page.locator('iframe[title="PDF preview · pdf"][src^="blob:"]').waitFor();
    await button("Preview text").click(); await page.getByLabel("File preview").filter({ hasText: "Alpha,2" }).waitFor();
    await page.waitForFunction(() => document.querySelector("video[controls]")?.videoWidth === 16);
    for (const t of ["First follow-up", "Second follow-up"]) await submit(t);
    await row("Second follow-up").waitFor();
    await row("Second follow-up").getByRole("button", { name: "Move prompt 2 up" }).click();
    await page.waitForFunction(() => document.querySelector(".turn-queue li p")?.textContent === "Second follow-up");
    await row("Second follow-up").getByRole("button", { name: "Edit", exact: true }).click();
    await page.getByLabel("Edit queued prompt").fill("Edited follow-up"); await button("Save").click();
    await row("Edited follow-up").getByRole("button", { name: "Steer now" }).click();
    await row("Edited follow-up").waitFor({ state: "detached" });
    await row("First follow-up").getByRole("button", { name: "Delete" }).click();
    await queued.waitFor({ state: "detached" });
    await submit("Use the index", "Shift+Enter");
    assert.equal(ui.log.find(r => r.p.endsWith("/steer")).body.text, "Use the index");

    ui.status("WAITING_USER_INPUT", answer);
    await text(answer.question).waitFor();
    await page.reload({ waitUntil: "domcontentloaded" }); await text(answer.question).waitFor();
    await text("Revision 2").waitFor();
    assert.equal(ui.log.filter(r => r.p.endsWith("/previews/83/open")).length, 2, "snapshot replay must never open a preview");
    await text("Index card").waitFor();
    await page.getByLabel("Alpha").check(); await page.getByLabel("Beta").check();
    await page.getByLabel("Additional answer").fill("Both, please"); await button("Send answer").click();
    await text(answer.question).waitFor({ state: "detached" });
    assert.deepEqual(ui.log.find(r => r.p.endsWith("/respond")).body.option_ids, ["a", "b"]);
    const reviews = [
      { tool_name: "github_get_pr", risk_reason: "tool_policy", proposed_args: { owner: "studio", repo: "notes", pull_number: 7 }, risk: "Safe Read", target: "notes" },
      { tool_name: "gmail_send_message", severity: "HIGH", proposed_args: { to: "reviewer@example.org" }, risk: "External Write", target: "reviewer@example.org" },
      { tool_name: "manage_file", severity: "HIGH", proposed_args: { operation: "delete", path: "draft.md" }, risk: "Destructive", target: "draft.md" },
    ];
    for (const [i, decision] of ["APPROVE", "MODIFY_AND_APPROVE", "REJECT"].entries()) {
      const { risk, target, ...proposal } = reviews[i];
      ui.status("WAITING_APPROVAL", { ...approval, ...proposal, interaction_id: "hitl-" + i, security_warning: "Forged warning", ...(decision === "REJECT" && {
        allowed_decisions: ["REJECT"], risk_reason: "uncertain_effect_requires_reconciliation" }) });
      await page.getByRole("region", { name: "Approval requested" }).waitFor();
      const preview = page.getByRole("region", { name: "Impact preview" });
      await preview.getByText(risk, { exact: true }).waitFor();
      await preview.getByText(target, { exact: true }).waitFor();
      assert.equal(await page.locator(".security-warning").count(), 0);
      if (decision === "MODIFY_AND_APPROVE") {
        await button("Edit arguments").click(); await page.getByLabel("Modified arguments").fill("bad-json");
        await button("Approve changes").click(); await text("Enter valid JSON arguments.").waitFor();
        await page.getByLabel("Modified arguments").fill('{"to":"second@example.org"}');
        await preview.getByText("second@example.org", { exact: true }).waitFor();
        await button("Approve changes").click();
      } else if (decision === "REJECT") {
        assert.equal(await button("Approve").count(), 0); assert.equal(await button("Edit arguments").count(), 0);
        await page.getByLabel("Feedback for the agent").fill("Needs review"); await button("Reject").click();
      } else await button("Approve").click();
      await page.getByRole("region", { name: "Approval requested" }).waitFor({ state: "detached" });
      const body = ui.log.filter(r => r.p.endsWith("/hitl")).at(-1).body;
      assert.equal(body.decision, decision);
      if (decision === "MODIFY_AND_APPROVE") assert.deepEqual(body.modified_args, { to: "second@example.org" });
      if (decision === "REJECT") assert.equal(body.feedback, "Needs review");
    }
    ui.status("WAITING_APPROVAL", { ...approval, interaction_id: "edge-command", tool_name: "edge_exec_command",
      allowed_decisions: ["APPROVE", "REJECT"], risk_reason: "tool_policy",
      proposed_args: { argv: ["formatter", "one arg", "input\u202etxt", "end\u200b"], cwd: "src" } });
    await text(/runs with your device account’s permissions/).waitFor();
    const commandReview = await page.getByLabel("Proposed arguments").innerText();
    assert(commandReview.includes("input\\u202etxt") && commandReview.includes("end\\u200b"));
    assert((await page.getByRole("region", { name: "Impact preview" }).innerText()).includes("input\\u202etxt"));
    assert.deepEqual(JSON.parse(commandReview), ui.run.interaction.proposed_args);
    assert.equal(await button("Edit arguments").count(), 0);
    await button("Reject").click();
    await page.getByRole("region", { name: "Approval requested" }).waitFor({ state: "detached" });
    ui.status("WAITING_APPROVAL", { ...approval, interaction_id: "ifc-intent", risk_reason: "UNALIGNED_INJECTION_SUSPECTED",
      severity: "HIGH", security_warning: "Forged warning", proposed_args: { title: "receipt\u202efile", detail: "<b>Untrusted label</b>" } });
    const security = page.locator(".security-warning[role=alert]");
    await security.waitFor();
    assert.match(await security.innerText(), /SECURITY WARNING: Action was NOT requested in your prompt/);
    assert.equal(await text("Forged warning").count(), 0);
    const proposal = page.getByLabel("Proposed arguments");
    assert((await proposal.innerText()).includes("receipt\\u202efile"));
    assert.equal(await proposal.locator("b").count(), 0);
    await button("Reject").click();
    await security.waitFor({ state: "detached" });
    assert.equal(ui.log.filter(r => r.p.endsWith("/hitl")).at(-1).body.interaction_id, "ifc-intent");
    await submit("Keep this item"); await row("Keep this item").waitFor();
    await button("Stop run").click();
    await page.locator(".run-strip").filter({ hasText: "Canceled" }).filter({ hasText: "Retry declined" }).waitFor();
    await row("Keep this item").waitFor();
    assert.equal(ui.log.at(-1).clear, "false");
    ui.run.id = "run-2"; ui.status("RUNNING");
    await button("Stop run").waitFor();
    await page.getByLabel("Clear queue on stop").check(); await button("Stop run").click();
    await queued.waitFor({ state: "detached" });
    assert.equal(ui.log.at(-1).clear, "true");
    await checkRecovery(page, ui, button);
    await page.reload({ waitUntil: "domcontentloaded" });
    await text("Steering instruction expired").first().waitFor();
    assert(ui.streams.some(seq => seq > 0), "reconnect resumes at a business cursor");
    await button("Collapse sidebar").click();
    await button("Expand sidebar").waitFor();
    await button("Expand sidebar").click();
    const plain = "Review latest issue <order id='q'/> ![remote](https://example.invalid/thumbnail)";
    ui.history.push({ session_id: sid, seq_no: ui.history.length + 1, id: "update", role: "assistant", modality: "TEXT", personal_pulse: true, text: plain });
    ui.emit("run.completed", { event_id: "update", personal_pulse: true }, "pulse-run");
    await page.locator(".history").getByText(plain, { exact: true }).waitFor();
    await button("Pulse inbox").click();
    const inbox = page.getByRole("dialog", { name: "Pulse inbox" });
    await inbox.getByText(plain, { exact: true }).waitFor();
    await inbox.getByRole("tab", { name: "This Conversation", selected: true }).waitFor();
    assert.equal(await inbox.locator("a,img,order").count(), 0);
    await inbox.getByLabel("Search updates").fill("unrelated");
    await text("No matching updates").waitFor();
    await inbox.getByLabel("Search updates").fill("issue");
    await button("Show in conversation").click();
    await page.locator(".turn-block.located").waitFor();
    await page.setViewportSize({ width: 375, height: 740 });
    const originItem = { session_id: "other", agent_id: "dot-default", agent_version: 1,
      created_at: new Date().toISOString(), source_events: [] };
    ui.inbox.push(
      { ...originItem, item_id: "report", source_run_id: "pulse-1", title: "Release notes", summary: "All checks passed.",
        urgency: "NORMAL", status: "INFO_ONLY" },
      { ...originItem, item_id: "proposal", source_run_id: "pulse-2", title: "Send release notes", summary: "Share the changes with product.",
        urgency: "HIGH", status: "PENDING_APPROVAL", action_kind: "connector_action", target_connector: "gmail",
        target_account_label: "Work", foreground_prompt: "Send the reviewed email.", action_hash: "ab".repeat(32),
        draft_payload: { subject: "New release", body: plain }, expires_at: new Date(Date.now() + 3600000).toISOString() },
    );
    await button("Pulse inbox").click();
    const globalTab = inbox.getByRole("tab", { name: "Global Inbox & Approvals", selected: true });
    await globalTab.getByText("1").waitFor();
    await globalTab.press("ArrowLeft");
    await inbox.getByRole("tab", { name: "This Conversation", selected: true }).press("ArrowRight");
    await inbox.getByText("High priority").waitFor();
    await inbox.getByText("gmail", { exact: true }).waitFor();
    await inbox.getByText("Work", { exact: true }).waitFor();
    await inbox.getByText("Send the reviewed email.").waitFor();
    await inbox.getByText(plain, { exact: true }).waitFor();
    assert.equal(await inbox.locator("a,img,order").count(), 0);
    assert(await inbox.locator(".pulse-results").evaluate(node => node.scrollWidth <= node.clientWidth));
    await button("Approve & Run").click();
    await inbox.getByText("Approved and queued").waitFor();
    assert.equal(await globalTab.getByText("1").count(), 0);
    assert.equal(await button("Approve & Run").count(), 0);
    await button("Dismiss").click();
    await inbox.getByText("Item dismissed.").waitFor();
    assert.deepEqual(ui.log.filter(entry => entry.p.startsWith("/inbox/")).map(entry => entry.p),
      ["/inbox/proposal/approve", "/inbox/report/dismiss"]);
    await button("Close inbox").click();
    await button("Open sessions").click();
    await button("Close sessions").waitFor();
    await page.keyboard.press("Escape");
    await button("Open sessions").waitFor();
    assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
    assert.deepEqual(direct, []); assert.deepEqual(errors, []); assert.deepEqual(ui.errors, []);
    console.log("Interactive workbench browser checks passed");
  } catch (err) {
    console.error({ errors, transport: ui.errors, alerts: await page.getByRole("alert").allTextContents(), history: (await page.locator(".history").allTextContents()).join(" ").slice(-650) });
    throw err;
  } finally { await browser.close(); }
}

module.exports = {installFixture, sid};
if(require.main===module)main().catch(e => { console.error(e); process.exitCode = 1; });

