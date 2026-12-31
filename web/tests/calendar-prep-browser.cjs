// Run after npm run build. Serve the built page and fixture BFF in Playwright,
// without opening a server, calling Google or storing credentials.
const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");
const path = require("node:path");
const { chromium } = require(process.env.LAMP_UI_PLAYWRIGHT || "playwright");
const { installFixture, sid } = require("./interactive-browser.cjs");

const origin = "http://127.0.0.1:3000";
const prefix = "https://www.googleapis.com/auth/";
const read = prefix + "calendar.readonly", owned = prefix + "calendar.events.owned", events = prefix + "calendar.events";
const account = (account_label, scopes, status = "ACTIVE") => ({ id: randomUUID(), account_label, scopes, status, provider: "google" });
const reader = account("Calendar watch", [read]);
const writer = account("Preparation", [read, owned]);
const other = account("Alternate", [events, read]);
const connections = [reader, writer, other, account("Mixed", [read, prefix + "gmail.readonly"]), account("Extra", [read, owned, events]),
  account("Revoked", [read], "REVOKED"), account("Inactive", [read, events], "REVOKED"), account("Wrong scope", [owned])];
const kind = "google_calendar_prep";
const menu = ["pulse_triggers", "pulse_personal_snapshots"];
const base = Date.parse("2026-09-30T14:00:00Z");
const instant = minutes => new Date(base + minutes * 60_000).toISOString();
const proposal = (id, start = 90, shift = -20) => ({
  item_id: "prep-" + id.repeat(64), agent_id: "dot-default", agent_version: 1, session_id: sid, source_run_id: randomUUID(),
  action_kind: "calendar_prep", target_connector: "gcal", target_account_label: writer.account_label,
  status: "PENDING_APPROVAL", title: "A meeting moved", summary: "Reserve time?", urgency: "NORMAL", action_hash: id.repeat(64),
  created_at: instant(-5), expires_at: instant(start - 15), source_events: [], foreground_prompt: "Reserve a private preparation block.",
  draft_payload: { previous_start: instant(start - shift), start: instant(start),
    prep_start: instant(start - 15), prep_end: instant(start), shift_minutes: shift },
});
const approved = (item, status) => ({ ...item, status: "APPROVED", execution_status: status, decided_at: instant(-1), approval_run_id: randomUUID() });

async function main() {
  const browser = await chromium.launch(process.env.LAMP_UI_BROWSER_EXECUTABLE
    ? { executablePath: process.env.LAMP_UI_BROWSER_EXECUTABLE }
    : { channel: process.env.LAMP_UI_BROWSER_CHANNEL || "chrome" });
  const page = await browser.newPage({ viewport: { width: 1366, height: 990 }, locale: "en-US", timezoneId: "America/New_York", serviceWorkers: "block" });
  page.setDefaultTimeout(12000);
  await page.clock.setFixedTime(base);
  await require("./built-workbench.cjs")(page, origin);
  const ui = await installFixture(page);
  const errors = [], grants = [], approvals = [];
  let trigger, behavior = "queued", unavailable = false, readback;
  let agentAccess = "missing";
  page.on("pageerror", error => errors.push(error.message));
  const button = (name, scope = page) => scope.getByRole("button", { name, exact: true });
  const capture = async label => {
    if (process.env.LAMP_CALENDAR_SHOTS) await page.screenshot({
      path: path.join(process.env.LAMP_CALENDAR_SHOTS, label + ".png"), animations: "disabled",
    });
  };
  const fits = async node => assert(await node.evaluate(el => el.scrollWidth <= el.clientWidth + 1), "Horizontal overflow");
  await page.route(origin + "/bff/v1/**", async route => {
    const request = route.request(), url = new URL(request.url());
    const endpoint = url.pathname.slice("/bff/v1".length), method = request.method();
    const json = (data, status = 200) => route.fulfill({ json: data, status });
    try {
      if (endpoint === "/agents/dot-default" && menu.includes("pulse_calendar_prep")) {
        assert.equal(method, "GET");
        assert.equal(request.headers().authorization, "Bearer fixture");
        if (agentAccess === "unknown") return json({ code: "forbidden" }, 403);
        const tools = agentAccess === "missing" ? [] : ["gcal_create_event"];
        const scopes = agentAccess === "owned" ? [read, owned] : [read, events, owned];
        return json({
          definition: { agent_id: "dot-default", latest_version: 2, status: "ACTIVE", owner_user_id: "another-user" },
          version: { agent_id: "dot-default", version: 2, system_prompt: "PRIVATE", tool_policy: {
            always_loaded_tools: ["gcal_list_events"], allowed_tools: tools, connector_scopes: { google: scopes } } },
        });
      }
      if (!/^\/(system|connectors|triggers|inbox)\b/.test(endpoint)) return route.fallback();
      assert.equal(request.headers().authorization, "Bearer fixture");
      if (endpoint === "/system/Capabilities") return json({ available: menu });
      if (endpoint === "/connectors") return json({ connections, configured_providers: ["google"] });
      if (endpoint === "/connectors/google/authorize") {
        grants.push(request.postDataJSON());
        return json({ code: "forbidden" }, 403);
      }
      if (endpoint === "/triggers" && method === "GET") return json(trigger ? [trigger] : []);
      if (/^\/triggers(\/[^/]+)?$/.test(endpoint)) {
        const spec = request.postDataJSON();
        assert.equal(method, trigger ? "PUT" : "POST");
        assert.equal(spec.session_id, sid);
        assert.equal(spec.agent_id, "dot-default");
        assert.equal(spec.kind, "CRON");
        if (trigger) {
          assert.equal(endpoint, "/triggers/" + trigger.id);
          assert.equal(request.headers()["if-match"], '"' + trigger.revision + '"');
          assert.equal(spec.operation_id, undefined);
        } else assert(spec.operation_id);
        assert.equal(spec.pause_reason, undefined);
        trigger = { ...spec, status: "ACTIVE", id: trigger?.id || randomUUID(), revision: (trigger?.revision ?? 0) + 1, updated_at: instant(0) };
        return json(trigger, method === "PUT" ? 200 : 201);
      }
      if (endpoint === "/inbox") {
        assert.equal(method, "GET");
        const status = url.searchParams.get("status");
        assert.equal(url.searchParams.get("limit"), "100");
        if (status === "APPROVED" && unavailable) return json({ code: "unavailable" }, 503);
        const items = ui.inbox.filter(item => item.status === status);
        if (readback && status === "APPROVED") items.push(readback);
        return json({ items });
      }
      if (endpoint.endsWith("/approve")) {
        const item = ui.inbox.find(row => endpoint === "/inbox/" + row.item_id + "/approve");
        assert.equal(method, "POST");
        assert.equal(item.status, "PENDING_APPROVAL");
        assert.deepEqual(request.postDataJSON(), { expected_action_hash: item.action_hash });
        const key = request.headers()["idempotency-key"];
        assert(key);
        approvals.push(key);
        if (behavior === "lost") return route.abort("connectionfailed");
        const result = approved(item, behavior === "queued" ? "QUEUED" : "VERIFIED");
        const receipt = { item: result, session_id: sid, execution_run_id: result.approval_run_id };
        if (behavior === "bad") return json({ ...receipt, execution_run_id: randomUUID() }, 202);
        Object.assign(item, result);
        if (behavior === "lostAfterCommit") return route.abort("connectionfailed");
        if (behavior === "conflict") return json({ code: "changed" }, 409);
        return json(receipt, 202);
      }
      return route.fallback();
    } catch (error) {
      errors.push(error.message);
      return route.abort().catch(() => {});
    }
  });
  try {
    await page.goto(origin);
    await page.getByLabel("Workspace handle").fill("reader");
    await button("Enter workspace").click();
    await button("Automations").click();
    const editor = page.getByRole("dialog");
    const pick = name => editor.getByRole("combobox", { name });
    const snapshot = pick("Read-only snapshot"), watch = pick("Watch · Read only"), prepare = pick("Prepare · After approval");
    const values = picker => picker.locator("option").evaluateAll(nodes => nodes.map(n => n.value));
    const create = button("Create trigger", editor), save = button("Save changes", editor);
    await button("Create trigger").click();
    assert(!(await values(snapshot)).includes(kind));
    await editor.getByText(/Meeting changes are unavailable/).waitFor();
    await button("Cancel", editor).click();
    menu.push("pulse_calendar_prep");
    const refreshed = page.waitForResponse(r => r.url().endsWith("/system/Capabilities"));
    await button("Refresh").click();
    await refreshed;
    await button("Create trigger").click();
    await snapshot.selectOption(kind);
    await editor.getByLabel("Schedule label").fill("Watch for meeting changes");
    await button("Every 5 minutes").click();
    await watch.locator('option[value="' + reader.id + '"]').waitFor({ state: "attached" });
    assert.deepEqual(await values(watch), ["", reader.id]);
    assert.deepEqual(await values(prepare), ["", writer.id, other.id]);
    assert(await create.isDisabled());
    await watch.selectOption(reader.id);
    assert(await create.isDisabled());
    await prepare.selectOption(writer.id);
    await editor.getByText("gcal_create_event", { exact: true }).waitFor();
    assert(!(await editor.innerText()).includes("PRIVATE"));
    assert(await create.isDisabled());
    const retry = button("Refresh accounts and calendar permissions", editor);
    agentAccess = "unknown";
    await retry.click();
    await editor.getByText(/Couldn’t verify this agent/).waitFor();
    await prepare.locator('option[value="' + writer.id + '"]').waitFor({ state: "attached" });
    assert(await create.isEnabled());
    assert(!(await editor.innerText()).includes("gcal_create_event"));
    agentAccess = "owned";
    await retry.click();
    await prepare.selectOption(other.id);
    await editor.getByText(/Choose a Calendar · Preparation \(owned\) connection/).waitFor();
    assert(await create.isDisabled());
    await prepare.selectOption(writer.id);
    assert(await create.isEnabled());
    assert.equal(trigger, undefined);
    agentAccess = "both";
    await capture("schedule");
    await create.click();
    await page.getByText("Trigger created.", { exact: true }).waitFor();
    assert.deepEqual(trigger.snapshot, { kind, connection_id: reader.id, prep_connection_id: writer.id });
    assert.equal(trigger.cron, "*/5 * * * *");
    await button("Edit").click();
    await prepare.locator('option[value="' + writer.id + '"]').waitFor({ state: "attached" });
    assert.equal(await prepare.inputValue(), writer.id);
    await prepare.selectOption(other.id);
    await button("Every 15 minutes").click();
    await save.click();
    await page.getByText("Trigger updated.", { exact: true }).waitFor();
    assert.equal(trigger.revision, 2);
    assert.equal(trigger.snapshot.prep_connection_id, other.id);
    other.status = "REVOKED";
    await button("Edit").click();
    await editor.getByText(/saved preparation connection is unavailable/).waitFor();
    assert(await save.isDisabled());
    await button("Cancel", editor).click();
    Object.assign(trigger, { pause_reason: "CONNECTION_UNAVAILABLE", revision: 3 });
    await button("Refresh").click();
    await page.getByText("Paused", { exact: true }).waitFor();
    await button("Edit").click();
    assert(await snapshot.isDisabled());
    assert.equal(await watch.inputValue(), "");
    assert(await save.isDisabled());
    await watch.selectOption(reader.id);
    await prepare.selectOption(writer.id);
    assert(await save.isEnabled());
    await page.setViewportSize({ width: 360, height: 780 });
    await fits(editor);
    await prepare.scrollIntoViewIfNeeded();
    await capture("reconnect");
    await save.click();
    await page.getByText("Trigger updated.", { exact: true }).waitFor();
    assert.equal(trigger.revision, 4);
    assert.equal(trigger.snapshot.prep_connection_id, writer.id);
    await page.setViewportSize({ width: 1366, height: 990 });
    await button("Connections").click();
    await page.locator("#account-label-google").fill("Fresh");
    for (const scope of [read, owned, events]) {
      const response = page.waitForResponse(r => r.url().endsWith("/connectors/google/authorize"));
      await page.getByLabel("Google permissions").selectOption(scope);
      await button("Connect Google").click();
      await response;
      assert.deepEqual(grants.at(-1), { account_label: "Fresh", scopes: scope === read ? [read] : [read, scope] });
    }

    const first = proposal("a");
    menu.push("proactive_inbox_metrics");
    ui.inbox.push(first);
    await page.goto(origin);
    const inbox = page.getByRole("dialog", { name: "Pulse inbox" });
    async function open() {
      await button("Pulse inbox").click();
      await inbox.getByRole("tab", { name: "Global Inbox & Approvals", selected: true }).waitFor();
    }
    const approve = button("Approve 15-minute block");
    const verified = inbox.getByText("Block verified", { exact: true });
    await open();
    await inbox.getByText("Moved 20 min earlier", { exact: true }).waitFor();
    await inbox.getByText("Preparation", { exact: true }).waitFor();
    await inbox.getByText(/Inbox activity/).waitFor();
    assert.deepEqual(await inbox.locator(".pulse-calendar time").evaluateAll(nodes => nodes.map(n => n.dateTime)),
      [instant(110), instant(90), instant(75), instant(90)]);
    await capture("approval");
    for (const [width, height] of [[1280, 720], [320, 760]]) {
      await page.setViewportSize({ width, height });
      await fits(inbox);
      await fits(inbox.locator(".pulse-results"));
      assert(await approve.evaluate(el => {
        const area = el.closest(".pulse-results").getBoundingClientRect();
        const button = el.getBoundingClientRect();
        return button.top >= area.top && button.bottom <= area.bottom + 1;
      }), "Calendar approval is clipped at " + width);
      await capture(width === 320 ? "narrow" : "short");
    }
    behavior = "lost";
    await approve.click();
    await inbox.getByText(/Couldn’t verify the response/).waitFor();
    behavior = "bad";
    await approve.click();
    await inbox.getByText(/Couldn’t verify the response/).waitFor();
    assert.equal(await verified.count(), 0);
    behavior = "queued";
    await approve.click();
    await inbox.getByText(/Awaiting confirmation/).waitFor();
    assert.equal(await verified.count(), 0);
    assert.equal(await approve.count(), 0);
    assert.equal(new Set(approvals).size, 1, "Lost or invalid responses must reuse the approval key");
    assert.equal(approvals.length, 3);
    first.execution_status = "VERIFIED";
    await verified.waitFor();
    assert.equal(approvals.length, 3);
    await button("Close inbox").click();
    await page.setViewportSize({ width: 1366, height: 990 });
    ui.inbox.push(approved(proposal("b"), "STALE"), approved(proposal("c"), "UNCERTAIN"), approved(proposal("d"), "FAILED"));
    await page.reload();
    await open();
    await verified.waitFor();
    await inbox.getByText(/Skipped · Details changed/).waitFor();
    await inbox.getByText(/Result uncertain/).waitFor();
    await inbox.getByText(/Stopped before writing/).waitFor();
    assert.equal(await approve.count(), 0);
    await capture("results");
    const refresh = () => button("Refresh inbox").click();
    ui.inbox.splice(0, ui.inbox.length, proposal("a", 10), proposal("b", 80, 25));
    ui.inbox[1].draft_payload.prep_end = instant(75);
    await refresh();
    await inbox.getByText("Expired", { exact: true }).waitFor();
    await inbox.getByText(/Couldn’t verify the calendar details/).waitFor();
    assert.equal(await approve.count(), 0);
    ui.inbox.splice(0, 2, proposal("e", 60, 25));
    unavailable = true;
    await refresh();
    await inbox.getByText(/Calendar results may be out of date/).waitFor();
    await inbox.getByText("Moved 25 min later", { exact: true }).waitFor();
    unavailable = false;
    readback = approved(ui.inbox[0], "UNCERTAIN");
    await refresh();
    await inbox.getByText(/Result uncertain/).waitFor();
    assert.equal(await approve.count(), 0, "Concurrent approval wins over pending");
    assert.equal(await inbox.locator(".pulse-item").count(), 1);
    readback = undefined;
    for (const [id, mode] of [["5", "conflict"], ["6", "lostAfterCommit"], ["7", "verified"]]) {
      behavior = mode;
      ui.inbox.splice(0, ui.inbox.length, proposal(id));
      await refresh();
      await approve.click();
      await verified.waitFor();
      assert.equal(await approve.count(), 0);
    }
    assert.equal(approvals.length, 6);
    assert.equal(new Set(approvals).size, 4);
    ui.inbox.splice(0, ui.inbox.length, proposal("8"));
    await refresh();
    await inbox.getByText(/Dismissing also mutes later changes to this meeting/).waitFor();
    await button("Dismiss", inbox).click();
    await inbox.getByText("Dismissed. Later changes to this occurrence are muted.", { exact: true }).waitFor();
    assert.equal(ui.inbox[0].status, "DISMISSED");
    assert.deepEqual([...errors, ...ui.errors], []);
    console.log("Calendar preparation passed. Exact OAuth grants, create, edit, reconnect, approvals, readback, recovery and mobile layout.");
  } catch (err) {
    console.error({ errors, transport: ui.errors, alerts: await page.getByRole("alert").allTextContents() });
    await capture("failure");
    throw err;
  } finally {
    await browser.close();
  }
}

main().catch(error => { console.error(error); process.exitCode = 1; });
