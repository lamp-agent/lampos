// Use the real memory-mode lampd for the configuration-only path. The second
// scenario supplies a test catalog and captures the UI contract locally. It
// never connects to Google and never arranges for a background task to run.
const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");
const { chromium } = require(process.env.LAMP_UI_PLAYWRIGHT || "playwright");

function loopback(value) {
  const url = new URL(value);
  assert(["localhost", "127.0.0.1", "[::1]"].includes(url.hostname));
  return url;
}

async function main() {
  const built = process.argv.includes("--built-page");
  if (built) assert(process.env.LAMP_AUTOMATIONS_BFF_URL, "Set LAMP_AUTOMATIONS_BFF_URL to a disposable loopback BFF");
  const origin = loopback(built ? process.env.LAMP_AUTOMATIONS_BFF_URL : process.env.LAMP_WORKBENCH_TEST_URL || "http://127.0.0.1:3000");
  const browser = await chromium.launch({ channel: process.env.LAMP_UI_BROWSER_CHANNEL || "chrome" });
  const page = await browser.newPage({ viewport: { width: 1366, height: 990 } });
  page.setDefaultTimeout(10000);
  const button = name => page.getByRole("button", { name, exact: true });
  const editor = page.getByRole("dialog");
  const submit = name => editor.getByRole("button", { name, exact: true });
  const source = editor.getByRole("combobox", { name: "Read-only snapshot" });
  const account = editor.getByRole("combobox", { name: "Google account" });
  const type = editor.getByRole("combobox", { name: "Trigger type" });
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  try {
    if (built) await require("./built-workbench.cjs")(page, origin.origin);
    if (process.env.LAMP_AUTOMATIONS_BFF_URL) {
      const upstream = loopback(process.env.LAMP_AUTOMATIONS_BFF_URL);
      await page.route(origin.origin + "/bff/v1/**", route => {
        const target = new URL(route.request().url());
        target.host = upstream.host;
        return route.continue({ url: target.href });
      });
    }
    await page.goto(origin.href);
    await page.getByLabel("Workspace handle").fill("pulse-" + randomUUID());
    await button("Enter workspace").click();
    if (process.argv.includes("--metrics")) {
      const metrics = "/bff/v1/inbox/metrics";
      const upstream = loopback(process.env.LAMP_AUTOMATIONS_BFF_URL || origin.href);
      assert.equal((await page.request.get(upstream.origin + metrics)).status(), 401);
      await button("Pulse inbox").click();
      await editor.getByRole("tab", { name: "Global Inbox & Approvals" }).click();
      const report = page.waitForResponse(response => new URL(response.url()).pathname === metrics);
      await editor.locator("summary").filter({ hasText: "Inbox activity" }).click();
      const response = await report;
      assert.equal(response.status(), 200);
      assert.match(response.headers()["cache-control"], /no-store/);
      const result = await response.json();
      assert.equal(result.proposed + result.info_only, 0);
      assert.equal(result.adoption_rate, null);
      assert.equal(result.verified_rate, null);
      await editor.getByText("No decisions").waitFor();
      await editor.getByText("No finished checks").waitFor();
      await button("Close inbox").click();
      console.log("Live BFF rejected an anonymous metrics read and returned an empty report for a fresh owner.");
    }
    await button("Automations").click();
    await page.getByText(/Configuration only. These triggers never run/).waitFor();
    await button("Create trigger").click();
    await editor.getByText(/disappear on restart/).waitFor();
    assert.equal(await source.count(), 0);
    await type.selectOption("EVENT_STREAM");
    await editor.getByLabel("Instruction").fill("Summarize incoming events");
    await submit("Save configuration").click();
    await page.getByText("Temporary configuration saved.").waitFor();
    await page.getByText("Configuration only", { exact: true }).waitFor();
    assert.equal(await button("Send test event").count(), 0);
    assert.equal(await page.getByText("Next run", { exact: true }).count(), 0);
    console.log("Live memory configuration saved. Snapshot and event execution controls unavailable.");

    // Browser contract fixture for the two supported templates and explicit
    // OAuth requests. Do not intercept sign-in, workspace or session loading.
    const scope = "https://www.googleapis.com/auth/";
    const row = (label, scopes, status = "ACTIVE", provider = "google") => ({
      id: randomUUID(), account_label: label, status, provider, scopes: scopes.map(s => scope + s),
    });
    const work = row("Work", ["calendar.events.readonly"]);
    const home = row("Home", ["calendar.readonly", "gmail.readonly"]);
    const mail = row("", ["gmail.readonly"]);
    const accounts = [work, home, mail, row("Revoked", ["gmail.readonly"], "REVOKED"),
      row("Mixed", ["gmail.readonly", "gmail.send"]), row("Unrelated", ["calendar.readonly", "drive.readonly"]),
      row("Wrong provider", ["gmail.readonly"], "ACTIVE", "github")];
    const api = origin.origin + "/bff/v1";
    let saved = [];
    let operation;
    let refuse = false;
    let pending = false;
    await page.route(api + "/system/Capabilities", route => route.fulfill({ json: {
      available: ["pulse_triggers", "pulse_personal_snapshots", "personal_connectors"],
    } }));
    await page.route(api + "/connectors", route => route.fulfill({ json: {
      providers: ["google"], configured_providers: ["google"], connections: accounts,
    } }));
    await page.route(api + "/connectors/google/authorize", route => {
      operation = route.request().postDataJSON();
      return route.fulfill({ status: 403, json: { code: "forbidden" } });
    });
    await page.route(api + "/triggers**", async route => {
      const req = route.request();
      if (req.method() === "GET") return route.fulfill({ json: saved });
      const spec = req.postDataJSON();
      operation = spec;
      if (refuse) return route.fulfill({ status: 403, json: { code: "forbidden" } });
      if (pending) return route.fulfill({ status: 409, json: { code: "trigger_pending_events" } });
      if (req.method() === "PUT") assert.equal(req.headers()["if-match"], '"1"');
      saved = [{ ...spec, id: saved[0]?.id ?? randomUUID(), status: "ACTIVE", revision: 1 + (saved[0]?.revision || 0),
        signed_events: false, created_at: new Date().toISOString(), updated_at: new Date().toISOString() }];
      return route.fulfill({ status: req.method() === "POST" ? 201 : 200, json: saved[0] });
    });
    await button("Refresh").click();
    await page.getByText(/cannot send email or write to connected apps/).waitFor();
    await button("Create trigger").click();
    assert.equal(await source.inputValue(), "");
    await editor.getByLabel("Instruction").fill("Prepare my morning briefing");
    await source.selectOption("google_calendar_next_24h");
    await account.locator('option[value="' + work.id + '"]').waitFor({ state: "attached" });
    assert.equal(await account.inputValue(), "");
    assert.equal(await submit("Create trigger").isDisabled(), true);
    assert.deepEqual(await account.locator("option").evaluateAll(opts => opts.map(o => o.value)), ["", work.id, home.id]);
    await account.selectOption(home.id);
    await source.selectOption("gmail_unread_counts");
    assert.equal(await account.inputValue(), "");
    assert.deepEqual(await account.locator("option").evaluateAll(opts => opts.map(o => o.value)), ["", home.id, mail.id]);
    await account.selectOption(mail.id);
    await type.selectOption("ONE_SHOT_TIMER");
    assert.equal(await source.count(), 0);
    await type.selectOption("EVENT_STREAM");
    assert.equal(await source.count(), 0);
    await type.selectOption("CRON");
    assert.equal(await source.inputValue(), "");
    await source.selectOption("google_calendar_next_24h");
    await account.selectOption(work.id);
    if (process.env.LAMP_AUTOMATIONS_SCREENSHOT) {
      await editor.screenshot({ path: process.env.LAMP_AUTOMATIONS_SCREENSHOT });
    }
    refuse = true;
    await submit("Create trigger").click();
    await editor.getByText(/Snapshot denied/).waitFor();
    assert.deepEqual(operation.snapshot, { kind: "google_calendar_next_24h", connection_id: work.id });
    refuse = false;
    await source.selectOption("gmail_unread_counts");
    await account.selectOption(mail.id);
    await submit("Create trigger").click();
    await page.getByText("Trigger created.", { exact: true }).waitFor();
    assert.deepEqual(operation.snapshot, { kind: "gmail_unread_counts", connection_id: mail.id });
    mail.status = "REVOKED";
    await button("Edit").click();
    await editor.getByText(/saved account is unavailable/).waitFor();
    assert.equal(await account.inputValue(), "");
    assert.equal(await submit("Save changes").isDisabled(), true);
    await page.setViewportSize({ width: 390, height: 844 });
    assert.equal(await editor.evaluate(el => el.scrollWidth <= el.clientWidth + 1), true);
    await source.selectOption("");
    await submit("Save changes").click();
    await page.getByText("Trigger updated.", { exact: true }).waitFor();
    assert.equal(Object.hasOwn(operation, "snapshot"), false);
    await page.setViewportSize({ width: 1366, height: 990 });
    saved = [{ ...saved[0], kind: "EVENT_STREAM" }];
    await button("Refresh").click();
    await button("Send test event").waitFor();
    await button("Edit").click();
    pending = true;
    await submit("Save changes").click();
    await editor.getByText(/stream has pending events/).waitFor();
    await submit("Cancel").click();
    await button("Connections").click();
    await page.getByLabel("Google permissions").selectOption(scope + "gmail.readonly");
    await page.locator("#account-label-google").fill("Briefing");
    const authorize = page.waitForResponse(res => res.url().endsWith("/connectors/google/authorize"));
    await button("Connect Google").click();
    await authorize;
    assert.deepEqual(operation, { account_label: "Briefing", scopes: [scope + "gmail.readonly"] });
    assert.deepEqual(errors, []);
    console.log("Browser fixture passed for fixed sources, read-only grants, denied and revoked accounts, edit and detach.");
  } catch (err) {
    console.error("Workbench alerts", await page.getByRole("alert").allTextContents());
    throw err;
  } finally {
    await browser.close();
  }
}

main().catch(error => { console.error(error); process.exitCode = 1; });
