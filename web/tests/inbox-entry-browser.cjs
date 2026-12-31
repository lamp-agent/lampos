// Serve the built workbench locally in Chromium with isolated personal inboxes.
const assert = require("node:assert/strict");
const { chromium } = require(process.env.LAMP_UI_PLAYWRIGHT || "playwright");
const { installFixture, sid } = require("./interactive-browser.cjs");

const origin = "http://127.0.0.1:3000", root = origin + "/bff/v1";
const main = { id: sid, agent_id: "dot-default", agent_version: 1, dot_id: "dot", kind: "PRIMARY_DOT", status: "ACTIVE" };
const task = { ...main, id: "task-two", title: "Budget review", kind: "TASK_SUBSESSION" };
const now = Date.parse("2026-11-04T14:00:00Z");
const stamp = minutes => new Date(now + minutes * 60_000).toISOString();
function item(title, expires) {
  return {
    item_id: title.toLowerCase().replaceAll(" ", "-"), session_id: task.id, agent_id: task.agent_id, agent_version: 1,
    title, summary: "Quarterly spend is within budget.", source_run_id: "pulse-scan", source_events: [],
    created_at: stamp(-5), urgency: "NORMAL",
    ...(!expires ? { status: "INFO_ONLY" } : {
      status: "PENDING_APPROVAL", expires_at: stamp(expires), action_kind: "foreground_task",
      foreground_prompt: "Summarize quarterly expenses.", action_hash: "ba".repeat(32),
    }),
  };
}

async function exercise(page) {
  page.setDefaultTimeout(12000);
  await page.clock.setFixedTime(now);
  await require("./built-workbench.cjs")(page, origin);
  const ui = await installFixture(page);
  const errors = [];
  page.on("pageerror", e => errors.push(e.message));
  let user = "owner", reads = 0, delayed, deny, wrongSession = false;
  await page.route(root + "/me", route => route.fulfill({ json: {
    user: { id: user, tenant_id: user === "business" ? "app.team" : "personal" },
    dot: { id: "dot" }, primary_session: main,
  } }));
  await page.route(root + "/inbox?*", async route => {
    const req = route.request();
    const status = new URL(req.url()).searchParams.get("status");
    reads++;
    if (req.method() !== "GET" || req.headers().authorization !== "Bearer fixture") errors.push("Unauthorized read");
    if (status === deny) return route.fulfill({ status: status === "PENDING_APPROVAL" ? 403 : 503, json: { code: "unavailable" } });
    const payload = { items: ui.inbox.filter(i => i.status === status) };
    if (delayed && status === "INFO_ONLY") await delayed;
    await route.fulfill({ json: payload }).catch(() => { /* a closed dialog aborts in-flight reads */ });
  });
  await page.route(root + "/triggers**", route => route.fulfill({ json: [] }));
  await page.route(/\/bff\/v1\/sessions\/task-two(?:[/?].*)?$/, async route => {
    const path = new URL(route.request().url()).pathname.split(task.id)[1];
    if (!path) return route.fulfill({ json: wrongSession ? main : task });
    if (path === "/im") return route.fulfill({ json: { session_id: task.id, lineage_revision: 0, cursor: 0, more: false, messages: [] } });
    if (path === "/snapshot") return route.fulfill({ json: { events: [], after_seq: 0, cursor: 0, more: false } });
    if (path === "/stream") {
      await new Promise(resolve => setTimeout(resolve, 1500));
      return route.fulfill({ contentType: "text/event-stream", body: ": ready\n\n" }).catch(() => {});
    }
    if (path !== "/queue" && path !== "/runs") errors.push("Unexpected task read");
    return route.fulfill({ json: [] });
  });

  const button = (name, target = page) => target.getByRole("button", { name, exact: true });
  const login = async who => {
    user = who;
    await page.getByLabel("Workspace handle").fill(who);
    await button("Enter workspace").click();
    await button("Open command palette").waitFor();
  };
  const bell = button("Pulse inbox"), dock = button("Inbox & approvals");
  const inbox = page.getByRole("dialog", { name: "Pulse inbox" });
  const close = async () => {
    await button("Close inbox", inbox).click();
    await inbox.waitFor({ state: "hidden" });
  };
  const empty = inbox.getByText("No pending approvals", { exact: true });
  const tab = (name, selected) => inbox.getByRole("tab", { name, selected });
  const global = tab("Global Inbox & Approvals", true);
  const titles = inbox.locator(".pulse-item h3");
  const photo = async name => {
    if (process.env.LAMP_CALENDAR_SHOTS) await page.screenshot({
      animations: "disabled", path: require("node:path").join(process.env.LAMP_CALENDAR_SHOTS, name + ".png"),
    });
  };

  await page.goto(origin);
  await login("owner");
  await bell.click();
  await global.waitFor();
  await empty.waitFor();
  await tab("This Conversation").click();
  await inbox.getByText("No updates in this conversation").waitFor();
  await button("View global inbox").click();
  await global.waitFor();
  await close();

  // A briefing from a different conversation belongs in the global list.
  ui.inbox.push(item("Morning briefing"));
  await bell.click();
  await global.waitFor();
  await titles.first().waitFor();
  assert.deepEqual(await titles.allTextContents(), ["Morning briefing"]);
  await close();

  // Simulate the period after the last badge poll. A fresh approval wins
  // over a current-chat update, and the earliest deadline wins over API order.
  ui.history.push({ id: "daily", session_id: sid, seq_no: 1, role: "assistant", personal_pulse: true, modality: "TEXT", text: "Today's local recap" });
  ui.emit("run.completed", { event_id: "daily", personal_pulse: true }, "pulse-run");
  await page.locator(".history").getByText("Today's local recap").waitFor();
  ui.inbox.push(item("Later decision", 600), item("First decision", 15));
  await bell.click();
  await global.getByText("2").waitFor();
  assert.deepEqual(await titles.allTextContents(), ["First decision", "Later decision", "Morning briefing"]);
  await photo("deadline");
  await tab("This Conversation").click();
  await inbox.getByText("Today's local recap").waitFor();
  await close();
  // Manual selection while a delayed feed arrives must win over automatic routing.
  let releaseRead;
  ui.inbox.push(item("Midday check", 120));
  delayed = new Promise(resolve => { releaseRead = resolve; });
  const pendingRead = page.waitForRequest(req => req.url().includes("status=INFO_ONLY"));
  await bell.click();
  await pendingRead;
  await tab("This Conversation").click();
  await inbox.getByText("Today's local recap").waitFor();
  delayed = undefined;
  releaseRead();
  await tab("Global Inbox & Approvals").getByText("3").waitFor();
  await tab("This Conversation", true).waitFor();
  await close();
  ui.inbox.pop();
  await dock.click();
  await global.waitFor();
  await inbox.getByLabel("Search updates").fill("First decision");
  await close();
  await page.keyboard.press("Control+k");
  await page.getByLabel("Search commands").fill("briefings");
  await page.getByRole("option", { name: /Inbox & approvals/ }).click();
  await global.waitFor();
  assert.equal(await inbox.getByLabel("Search updates").inputValue(), "");
  await close();

  // Navigation from another view opens the same actions without changing
  // the current view or suggesting that it has a chat transcript.
  await button("Automations").click();
  await page.waitForURL(/view=automations/);
  await dock.click();
  await titles.first().waitFor();
  assert.equal(await inbox.getByRole("tab").count(), 0);
  await close();
  assert.equal(new URL(page.url()).searchParams.get("view"), "automations");
  await button("Lumi").click();
  await bell.waitFor();
  await page.setViewportSize({ width: 375, height: 760 });
  await button("Open sessions").click();
  await dock.click();
  await global.getByText("2").waitFor();
  assert(await inbox.evaluate(node => node.scrollWidth <= node.clientWidth + 1));
  await photo("mobile");
  wrongSession = true;
  await button("Open conversation", inbox.locator("article").first()).click();
  await inbox.getByText("Couldn’t open this conversation.").waitFor();
  wrongSession = false;
  await button("Open conversation", inbox.locator("article").first()).click();
  await page.getByRole("heading", { name: task.title }).waitFor();
  await inbox.waitFor({ state: "hidden" });
  await bell.click();
  await tab("This Conversation").click();
  await button("Review pending approvals").click();
  await global.waitFor();
  assert.equal(await inbox.getByText("Today's local recap").count(), 0);
  await close();

  await page.setViewportSize({ width: 1280, height: 720 });
  deny = "INFO_ONLY";
  await dock.click();
  await inbox.getByText(/Briefings couldn’t load/).waitFor();
  assert.deepEqual(await titles.allTextContents(), ["First decision", "Later decision"]);
  await close();
  ui.inbox.length = 0;
  deny = "APPROVED";
  await dock.click();
  await inbox.getByText(/Calendar results may be out of date/).waitFor();
  assert.equal(await empty.count(), 0);
  deny = "PENDING_APPROVAL";
  await button("Refresh inbox").click();
  await inbox.getByText(/Couldn’t load your inbox/).waitFor();
  assert.equal(await empty.count(), 0);
  await close();

  // An old response must not cross logout or repopulate another account.
  deny = undefined;
  let release;
  delayed = new Promise(resolve => { release = resolve; });
  ui.inbox.push(item("For first owner only"));
  const waiting = page.waitForRequest(req => req.url().includes("status=INFO_ONLY"));
  await dock.click();
  await waiting;
  await inbox.getByText("Loading inbox…").waitFor();
  assert.equal(await empty.count(), 0);
  await close();
  await button("Sign out").click();
  ui.inbox.length = 0;
  ui.history.length = 0;
  ui.journal.length = 0;
  delayed = undefined;
  await login("second");
  await dock.click();
  await empty.waitFor();
  release();
  assert.equal(await titles.count(), 0);
  await close();
  await button("Sign out").click();
  await page.getByLabel("Workspace handle").waitFor();
  const before = reads;
  await login("business");
  await button("Open command palette").click();
  await page.getByLabel("Search commands").fill("Inbox & approvals");
  await page.getByText("No matching commands.").waitFor();
  assert.equal(await bell.count(), 0);
  assert.equal(await dock.count(), 0);
  assert.equal(reads, before);
  assert.deepEqual([...errors, ...ui.errors], []);
}

async function run() {
  const browser = await chromium.launch(process.env.LAMP_UI_BROWSER_EXECUTABLE
    ? { executablePath: process.env.LAMP_UI_BROWSER_EXECUTABLE }
    : { channel: process.env.LAMP_UI_BROWSER_CHANNEL || "chrome" });
  try {
    const page = await browser.newPage({ viewport: { width: 1280, height: 720 }, locale: "en-US", timezoneId: "America/New_York", serviceWorkers: "block" });
    await exercise(page);
    console.log("Inbox entries passed. Approval order, chat updates, scoped navigation, account changes and mobile layout.");
  } finally {
    await browser.close();
  }
}
run().catch(error => { console.error(error); process.exitCode = 1; });
