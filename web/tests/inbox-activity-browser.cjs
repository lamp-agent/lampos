// Exercise the built Pulse inbox with no external services or active user accounts.
const assert = require("node:assert/strict");
const { chromium } = require(process.env.LAMP_UI_PLAYWRIGHT || "playwright");
const { installFixture, sid } = require("./interactive-browser.cjs");

const origin = "http://127.0.0.1:3000";
const totals = {
  window_start: "2026-12-01T00:00:00Z", as_of: "2026-12-31T00:00:00Z",
  proposed: 125, pending: 59, approved: 50, dismissed: 10, expired: 6, info_only: 119,
  calendar_approved: 30, queued: 10, verified: 10, stale: 5, conflicts: 3, uncertain: 3, failed: 2,
  adoption_rate: 50 / 60, verified_rate: 0.5,
};

async function main() {
  const browser = await chromium.launch(process.env.LAMP_UI_BROWSER_EXECUTABLE
    ? { executablePath: process.env.LAMP_UI_BROWSER_EXECUTABLE }
    : { channel: process.env.LAMP_UI_BROWSER_CHANNEL || "chrome" });
  try {
    const page = await browser.newPage({ locale: "en-US", timezoneId: "UTC", serviceWorkers: "block" });
    page.setDefaultTimeout(10000);
    await require("./built-workbench.cjs")(page, origin);
    const ui = await installFixture(page);
    const errors = [], requests = [];
    let enabled = true, status = 200, body = totals, delayed;
    page.on("pageerror", e => errors.push(e.message));
    ui.inbox.push({ item_id: "request", session_id: sid, source_run_id: "pulse-1", agent_id: "dot-default", agent_version: 1,
      title: "Draft a report", summary: "Prepare highlights.", urgency: "NORMAL", status: "PENDING_APPROVAL",
      action_kind: "foreground_task", action_hash: "ab".repeat(32), created_at: new Date().toISOString(), source_events: [] });
    await page.route(origin + "/bff/v1/system/Capabilities", route => route.fulfill({ json: {
      available: enabled ? ["proactive_inbox_metrics"] : [],
    } }));
    await page.route(origin + "/bff/v1/auth/refresh", route => route.fulfill({ status: 401, json: { code: "expired" } }));
    await page.route(origin + "/bff/v1/inbox/metrics**", async route => {
      const request = route.request();
      requests.push([request.method(), request.url(), request.headers().authorization]);
      const result = { status, json: status === 200 ? body : { code: "denied", detail: "private receipt" } };
      if (delayed) await delayed;
      await route.fulfill(result).catch(() => { /* A closed report aborts its pending read. */ });
    });
    const button = name => page.getByRole("button", { name, exact: true });
    const inbox = page.getByRole("dialog", { name: "Pulse inbox" });
    const summary = inbox.locator("summary").filter({ hasText: "Inbox activity" });
    const report = inbox.locator(".pulse-report");
    const open = async () => {
      await button("Pulse inbox").click();
      await inbox.getByRole("tab", { name: "Global Inbox & Approvals" }).click();
    };
    const retry = async () => {
      await summary.click();
      await report.waitFor({ state: "detached" });
      await summary.click();
    };
    const shot = async name => {
      if (process.env.LAMP_CALENDAR_SHOTS) await page.screenshot({
        path: require("node:path").join(process.env.LAMP_CALENDAR_SHOTS, name + ".png"), animations: "disabled",
      });
    };

    await page.goto(origin);
    await page.getByLabel("Workspace handle").fill("reader");
    await button("Enter workspace").click();
    await open();
    await summary.waitFor();
    assert.equal(requests.length, 0);
    await summary.click();
    await report.getByText("83.3%").waitFor();
    await report.getByText("50%").waitFor();
    await report.getByText(/125 proposed/).waitFor();
    await report.getByText(/5 skipped · 3 due to a scheduling conflict/).waitFor();
    assert.equal(requests.length, 1);
    await shot("activity");
    await page.setViewportSize({ width: 320, height: 760 });
    assert(await inbox.locator(".pulse-results").evaluate(node => node.scrollWidth <= node.clientWidth + 1));
    await shot("activity-mobile");
    body = { ...totals, pending: 58, approved: 51, adoption_rate: 51 / 61 };
    await button("Approve & Run").click();
    await report.getByText(/Approved 51 of 61/).waitFor();
    assert.equal(requests.length, 2, "Report must read through after a decision");
    body = { ...totals, proposed: 5, pending: 3, approved: 0, dismissed: 0, expired: 2, calendar_approved: 0,
      queued: 0, verified: 0, stale: 0, conflicts: 0, uncertain: 0, failed: 0, adoption_rate: null, verified_rate: null };
    await retry();
    await report.getByText("No decisions").waitFor();
    await report.getByText("No finished checks").waitFor();
    assert(!((await report.innerText()).includes("%")));
    body = { ...totals, verified_rate: 1 };
    await retry();
    await report.getByText(/Couldn’t verify/).waitFor();
    status = 503;
    await retry();
    await report.getByText(/Couldn’t load/).waitFor();
    assert(!((await report.innerText()).includes("private receipt")));

    let release;
    body = totals;
    status = 200;
    delayed = new Promise(resolve => { release = resolve; });
    const pending = page.waitForRequest(origin + "/bff/v1/inbox/metrics");
    await retry();
    await pending;
    status = 403;
    delayed = undefined;
    await retry();
    await report.getByText(/don’t have access/).waitFor();
    release();
    assert.equal(await report.locator("strong").count(), 0);
    await button("Close inbox").click();
    enabled = false;
    const caps = page.waitForResponse(origin + "/bff/v1/system/Capabilities");
    await open();
    await caps;
    assert.equal(await summary.count(), 0);
    await button("Close inbox").click();

    enabled = true;
    status = 401;
    await open();
    await summary.click();
    await page.getByLabel("Workspace handle").waitFor();
    assert.equal(await report.count(), 0);
    assert.deepEqual([...errors, ...ui.errors], []);
    for (const request of requests) assert.deepEqual(request, ["GET", origin + "/bff/v1/inbox/metrics", "Bearer fixture"]);
    console.log("Inbox activity passed. Lazy reads, owner totals, null rates, decisions, authorization changes and mobile layout.");
  } finally {
    await browser.close();
  }
}

main().catch(error => { console.error(error); process.exitCode = 1; });
