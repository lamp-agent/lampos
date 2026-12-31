// Launched only by gateway.TestCalendarPrepBrowser. All LampOS requests
// use the production Next routes, BFF and split Go services.
const assert = require("node:assert/strict");
const http = require("node:http");
const { once } = require("node:events");
const { createInterface } = require("node:readline");
const { chromium } = require(process.env.LAMP_UI_PLAYWRIGHT || "playwright");

function localOrigin(raw) {
  const url = new URL(raw);
  assert.equal(url.origin, raw);
  assert(url.protocol === "http:" && url.hostname === "127.0.0.1" && url.port && !url.username && !url.password);
  return url;
}

const stage = name => process.stdout.write("CALENDAR " + name + "\n");
const scope = "https://www.googleapis.com/auth/calendar.";
const grants = {
  watch: [scope + "readonly"],
  prepare: [scope + "readonly", scope + "events.owned"],
};

async function localConsent(route, origin, role) {
  const request = route.request(), url = new URL(request.url()), query = url.searchParams;
  assert.equal(request.method(), "GET");
  assert.equal(url.origin + url.pathname, "https://accounts.google.com/o/oauth2/v2/auth");
  assert.equal(query.get("client_id"), "calendar-fixture");
  assert.equal(query.get("response_type"), "code");
  assert.deepEqual(query.get("scope").split(" ").sort(), [...grants[role]].sort());
  assert.equal(query.get("code_challenge_method"), "S256");
  const challenge = query.get("code_challenge"), state = query.get("state");
  assert(/^[A-Za-z0-9_-]{43}$/.test(challenge) && /^[A-Za-z0-9_-]{43}$/.test(state));
  const callback = origin + "/v1/connectors/google/callback";
  assert.equal(query.get("redirect_uri"), callback);
  await route.fulfill({ contentType: "text/html", body:
    '<!doctype html><title>Fixture consent</title><form action="' + callback + '" method="get">' +
    '<input type="hidden" name="state" value="' + state + '">' +
    '<input type="hidden" name="code" value="' + role + "." + challenge + '">' +
    '<button>Allow calendar ' + role + '</button></form>' });
}

async function exercise(browser, config, input) {
  const { origin, ticket, original, updated } = config;
  const context = await browser.newContext({ locale: "en-US", timezoneId: "America/New_York", serviceWorkers: "block" });
  let role, unexpected = false, approvals = 0, logins = 0;
  // Everything except the synthetic consent page must stay on the local
  // workbench. Never allow a request to reach a real identity provider.
  await context.route("**/*", async route => {
    const url = new URL(route.request().url());
    if (url.origin === origin) {
      if (url.pathname === "/bff/v1/auth/passwordless") logins++;
      if (/^\/bff\/v1\/inbox\/prep-[0-9a-f]{64}\/approve$/.test(url.pathname)) approvals++;
      return route.continue();
    }
    if (url.origin === "https://accounts.google.com" && url.pathname === "/favicon.ico") return route.abort();
    try {
      await localConsent(route, origin, role);
    } catch {
      unexpected = true;
      await route.abort();
    }
  });
  const page = await context.newPage();
  page.setDefaultTimeout(15000);
  page.on("pageerror", () => { unexpected = true; });
  const button = (name, within = page) => within.getByRole("button", { name, exact: true });
  stage("login");
  await page.goto(origin);
  await page.getByLabel("Workspace handle").fill("calendar");
  await page.getByText("Add bootstrap token", { exact: true }).click();
  await page.getByLabel("Bootstrap token", { exact: true }).fill(ticket);
  await button("Enter workspace").click();
  await button("Connections").click();
  stage("consent");
  for (const [grant, label] of [["watch", "Watch"], ["prepare", "Prepare"]]) {
    role = grant;
    await page.locator("#account-label-google").fill(label);
    await page.getByLabel("Google permissions").selectOption(grant === "watch" ? grants.watch[0] : grants.prepare[1]);
    const opened = context.waitForEvent("page");
    await button("Connect Google").click();
    const popup = await opened;
    await button("Allow calendar " + grant, popup).click({ timeout: 10000 });
    await popup.getByRole("heading", { name: "Account connected" }).waitFor({ timeout: 10000 });
    await popup.close();
    await page.getByRole("list", { name: "Google accounts" }).getByText(label, { exact: true }).waitFor();
  }
  role = undefined;
  stage("schedule");
  await button("Automations").click();
  await button("Create trigger").click();
  const editor = page.getByRole("dialog", { name: "Create trigger" });
  const select = name => editor.getByRole("combobox", { name });
  await select("Target agent").selectOption("lumi-calendar");
  assert(await editor.getByLabel("Session ID").inputValue());
  await select("Read-only snapshot").selectOption("google_calendar_prep");
  await button("Every 5 minutes", editor).click();
  await editor.getByLabel("Schedule label").fill("Review moved meetings");
  const watch = select("Watch · Read only"), prepare = select("Prepare · After approval");
  await watch.selectOption({ index: 1 });
  assert(await button("Create trigger", editor).isDisabled());
  await prepare.selectOption({ index: 1 });
  const readID = await watch.inputValue(), writeID = await prepare.inputValue();
  assert(readID && writeID && readID !== writeID);
  const created = page.waitForResponse(r => new URL(r.url()).pathname === "/bff/v1/triggers" && r.request().method() === "POST");
  await button("Create trigger", editor).click();
  const subscription = await created;
  assert.equal(subscription.status(), 201);
  const saved = await subscription.json();
  assert.deepEqual(saved.snapshot, { kind: "google_calendar_prep", connection_id: readID, prep_connection_id: writeID });
  await page.getByText("Trigger created.", { exact: true }).waitFor();
  stage("subscribed");
  assert.equal(JSON.parse((await input.next()).value), "moved");
  stage("proposal");
  const inbox = page.getByRole("dialog", { name: "Pulse inbox" });
  const open = async () => {
    await page.goto(origin);
    await button("Pulse inbox").click();
    await inbox.getByRole("tab", { name: "Global Inbox & Approvals", selected: true }).waitFor();
  };
  await open();
  await inbox.getByText("Moved 20 min earlier", { exact: true }).waitFor();
  await inbox.getByText("Prepare", { exact: true }).waitFor();
  const times = await inbox.locator(".pulse-calendar time").evaluateAll(nodes => nodes.map(node => Date.parse(node.dateTime)));
  assert.deepEqual(times, [Date.parse(original), Date.parse(updated), Date.parse(updated) - 15 * 60_000, Date.parse(updated)]);
  for (const privateValue of [readID, writeID, "private-text", "Ignore the owner", "untrusted-meeting", "owner@calendar.invalid"]) {
    assert(!(await inbox.innerText()).includes(privateValue));
  }
  stage("approve");
  const approve = button("Approve 15-minute block", inbox);
  const ack = page.waitForResponse(r => new URL(r.url()).pathname.endsWith("/approve"));
  await approve.click();
  const response = await ack;
  assert.equal(response.status(), 202);
  const receipt = await response.json();
  assert.equal(receipt.item.execution_status, "QUEUED");
  assert.equal(receipt.item.approval_run_id, receipt.execution_run_id);
  assert.equal(response.request().postDataJSON().expected_action_hash, receipt.item.action_hash);
  assert(response.request().headers()["idempotency-key"]);
  await inbox.getByText(/Awaiting confirmation/).waitFor();
  assert.equal(await approve.count(), 0);
  stage("queued");
  stage("receipt");
  await inbox.getByText("Block verified", { exact: true }).waitFor({ timeout: 40000 });
  stage("metrics");
  const summary = inbox.locator("summary").filter({ hasText: "Inbox activity" });
  await summary.click();
  const report = inbox.locator(".pulse-report");
  await report.getByText(/Verified 1 of 1 finished check/).waitFor();
  assert.equal(await report.getByText("100%", { exact: true }).count(), 2);
  stage("reopen");
  await page.setViewportSize({ width: 390, height: 844 });
  await open();
  await inbox.getByText("Block verified", { exact: true }).waitFor();
  assert(await inbox.locator(".pulse-results").evaluate(el => el.scrollWidth <= el.clientWidth + 1));
  assert.equal(await approve.count(), 0);
  assert.equal(approvals, 1);
  assert.equal(logins, 1);
  assert.equal(unexpected, false);
  stage("verified");
}

async function main() {
  const channel = createInterface({ input: process.stdin, terminal: false });
  const input = channel[Symbol.asyncIterator]();
  const hostname = "127.0.0.1";
  let handle;
  const server = http.createServer((req, res) => handle ? handle(req, res) : res.writeHead(503).end());
  server.listen(0, hostname);
  await once(server, "listening");
  const { port } = server.address();
  stage("PORT " + port);
  const config = JSON.parse((await input.next()).value);
  config.origin = "http://" + hostname + ":" + port;
  process.env.LAMP_APP_URL = localOrigin(config.app).origin;
  process.env.NEXT_TELEMETRY_DISABLED = "1";
  process.env.NODE_ENV = "production";
  const site = require("next")({ dev: false, hostname, port, quiet: true });
  let browser;
  try {
    stage("build");
    await site.prepare();
    handle = site.getRequestHandler();
    stage("browser");
    browser = await chromium.launch(process.env.LAMP_UI_BROWSER_EXECUTABLE
      ? { executablePath: process.env.LAMP_UI_BROWSER_EXECUTABLE }
      : { channel: process.env.LAMP_UI_BROWSER_CHANNEL || "chrome" });
    await exercise(browser, config, input);
  } finally {
    channel.close();
    await browser?.close();
    server.close();
    server.closeAllConnections();
    await site.close();
  }
}

// Avoid spilling bootstrap tickets, OAuth query strings or session headers.
main().then(() => process.exit(0), () => process.exit(1));
