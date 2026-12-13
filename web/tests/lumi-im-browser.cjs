// Run against a fresh local lamp.loopback.yaml and production Web build.
// The only intercepted responses below are explicit transport failure cases.
const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");
const { chromium } = require(process.env.LAMP_UI_PLAYWRIGHT || "playwright");

async function main() {
  const origin = new URL(process.env.LAMP_WORKBENCH_TEST_URL || "http://127.0.0.1:3000");
  assert(["localhost", "127.0.0.1", "[::1]"].includes(origin.hostname));
  const browser = await chromium.launch({ channel: process.env.LAMP_UI_BROWSER_CHANNEL || "chrome" });
  try {
    const page = await browser.newPage({ viewport: { width: 1400, height: 900 }, reducedMotion: "reduce" });
    page.setDefaultTimeout(15000);
    const errors = [];
    page.on("pageerror", error => errors.push(error.name));
    const button = name => page.getByRole("button", { name, exact: true });
    const im = "**/bff/v1/sessions/*/im?*";
    const snapshot = "**/bff/v1/sessions/*/snapshot?*";
    const live = () => page.locator(".stage-header .connection.online").waitFor();
    const text = "A repeated answer " + randomUUID();
    const reply = page.locator("article.message.assistant").filter({ hasText: text });
    const utterance = page.locator("article.message.user").filter({ hasText: text });
    const handle = "ledger-" + randomUUID();
    const feedbackPath = /^\/bff\/v1\/runs\/([^/]+)\/feedback$/;
    const votes = [];
    const report = page.getByRole("dialog", { name: "Report a problem" });
    const choice = name => report.getByRole("button", { name, exact: true });
    const answer = index => page.locator(".turn-block").filter({ has: reply }).nth(index);
    const openReport = async index => {
      await answer(index).getByRole("button", { name: "Report a problem", exact: true }).click();
      await report.waitFor();
    };
    const submit = async (run, body, status, retry = false) => {
      const response = page.waitForResponse(r => feedbackPath.test(new URL(r.url()).pathname));
      await choice(retry ? "Try again" : "Send feedback").click();
      assert.equal((await response).status(), status);
      assert.deepEqual(votes.at(-1), { method: "POST", run, body });
      await report.waitFor({ state: "hidden" });
    };
    let legacyReads = 0;
    page.on("request", req => {
      const path = new URL(req.url()).pathname;
      if (/^\/bff\/v1\/sessions\/[^/]+\/events$/.test(path)) legacyReads++;
      const match = path.match(feedbackPath);
      if (match) votes.push({ method: req.method(), run: match[1], body: req.postDataJSON() });
    });
    const signIn = async name => {
      await page.getByLabel("Workspace handle").fill(name);
      const first = page.waitForResponse(r => r.url().includes("/im?after_seq=0&") && r.status() === 200);
      await button("Enter workspace").click();
      const result = await (await first).json();
      assert(result.session_id && result.lineage_revision >= 0);
      await live();
      return result;
    };
    const send = async (value, count) => {
      await page.getByLabel("Message", { exact: true }).fill(value);
      await button("Send message").click();
      await page.locator("article.message.assistant .narrative").filter({ hasText: value }).nth(count - 1).waitFor();
      await page.locator('button[aria-label="Send message"]').waitFor();
    };
    const counts = async expected => {
      if (expected) await reply.nth(expected - 1).waitFor();
      assert.equal(await utterance.count(), expected);
      assert.equal(await reply.count(), expected);
    };
    await page.goto(origin.origin);
    const initial = await signIn(handle);
    assert.equal(initial.messages.length, 0);
    await send(text, 1);
    await send(text, 2);
    await counts(2);
    assert.equal(legacyReads, 0);

    // Rebuild plain answers from IM while rich replay is unavailable. On
    // reconnect each rich answer replaces, rather than appends to, its row.
    const unavailable = status => route => route.fulfill({ status, json: { code: "unavailable" } });
    await page.route(snapshot, unavailable(503));
    const firstPage = page.waitForResponse(r => r.url().includes("/im?after_seq=0&") && r.status() === 200);
    await page.reload();
    const ledger = await (await firstPage).json();
    const ids = ledger.messages.filter(m => m.role === "assistant" && m.text === text).map(m => m.run_id);
    assert.equal(ids.length, 2);
    assert(ids.every(Boolean) && ids[0] !== ids[1], "each committed reply needs its own run");
    await counts(2);
    assert.equal(await reply.locator(".narrative").count(), 0);
    assert.equal(await button("Report a problem").count(), 2);
    await openReport(0);
    assert.equal(await report.locator("input,textarea,[contenteditable]").count(), 0);
    assert.equal(await report.locator("[aria-pressed]").count(), 5);
    await choice("Wrong tool").click();
    await choice("Cancel").click();
    await report.waitFor({ state: "hidden" });
    assert.equal(votes.length, 0);
    await page.unroute(snapshot);
    await live();
    await reply.locator(".narrative").nth(1).waitFor();
    await counts(2);

    // A lost response permits one explicit retry, keeping the same reason.
    // Both successful reports below are sent to the actual local BFF.
    await openReport(0);
    assert.equal(await report.locator('[aria-pressed="true"]').count(), 0);
    await choice("Incorrect answer").click();
    await choice("Missed context").click();
    assert.equal(await report.locator('[aria-pressed="true"]').count(), 1);
    assert.equal(await choice("Missed context").getAttribute("aria-pressed"), "true");
    if (process.env.LAMP_LUMI_FEEDBACK_SCREENSHOT) {
      await page.screenshot({ path: process.env.LAMP_LUMI_FEEDBACK_SCREENSHOT, animations: "disabled" });
    }
    const reasoned = { rating: "negative", reason: "missed_context" };
    const plain = { rating: "negative" };
    await page.route("**/bff/v1/runs/*/feedback", unavailable(503), { times: 1 });
    await choice("Send feedback").evaluate(el => { el.click(); el.click(); });
    await report.getByRole("alert").waitFor();
    assert.equal(votes.length, 1);
    assert.deepEqual(votes[0], { method: "POST", run: ids[0], body: reasoned });
    assert(await choice("Missed context").isDisabled());
    await submit(ids[0], reasoned, 204, true);
    await answer(0).getByText("Feedback sent", { exact: true }).waitFor();
    await openReport(1);
    await choice("Slow response").click();
    await choice("Slow response").click();
    await submit(ids[1], plain, 204);
    await answer(1).getByText("Feedback sent", { exact: true }).waitFor();
    assert.equal(votes.length, 3);
    assert(await page.evaluate(markers => {
      const stored = JSON.stringify([localStorage, sessionStorage]);
      return markers.every(marker => !stored.includes(marker));
    }, [text, ...ids, "missed_context", "slow_response"]));

    // A fresh session timeline must discard every old async callback.
    await button("Fork from here").last().click();
    await page.getByRole("dialog", { name: "Fork branch" }).getByRole("button", { name: "Fork branch" }).click();
    const branch = page.getByLabel("Switch branch");
    await branch.waitFor();
    assert.notEqual(await branch.inputValue(), initial.session_id);
    await live();
    await counts(2);
    assert.equal(await page.locator(".reply-feedback").count(), 0, "inherited replies cannot be reported");
    const privateTurn = "Only in this branch " + randomUUID();
    await send(privateTurn, 1);
    await branch.selectOption(initial.session_id);
    await reply.locator(".narrative").nth(1).waitFor();
    await counts(2);
    assert.equal(await page.locator("article.message").filter({ hasText: privateTurn }).count(), 0);
    await openReport(0);
    await choice("Missed context").click();
    await submit(ids[0], reasoned, 204);

    await page.route(im, unavailable(403));
    await page.reload();
    await page.getByRole("heading", { name: "Conversation unavailable" }).waitFor();
    await counts(0);
    assert.equal(legacyReads, 0);
    await page.unroute(im);
    await button("Try again").click();
    await live();
    await counts(2);
    await page.route(im, route => route.fulfill({ status: 404, contentType: "text/plain", body: "404 page not found" }));
    await page.reload();
    await live();
    await counts(2);
    assert(legacyReads > 0);
    assert.equal(await page.locator(".reply-feedback").count(), 0, "legacy history lacks a committed IM identity");
    await page.unroute(im);

    await button("Sign out").click();
    const other = await signIn("other-" + randomUUID());
    assert.notEqual(other.session_id, initial.session_id);
    await counts(0);
    await send(text, 1);
    await button("Report a problem").waitFor();
    assert.equal(await button("Feedback sent").count(), 0);
    assert.equal(votes.length, 4);
    await button("Sign out").click();
    const reopened = await signIn(handle);
    assert.equal(reopened.session_id, initial.session_id);
    const messages = reopened.messages.filter(m => m.text === text);
    assert.equal(new Set(messages.map(m => m.message_id)).size, 4);
    assert.equal(messages.length, 4);
    await counts(2);
    await openReport(0);
    await choice("Incomplete task").click();
    await submit(ids[0], { rating: "negative", reason: "incomplete_task" }, 409);
    await answer(0).getByText("Already reported · original reason unchanged").waitFor();
    await openReport(1);
    await submit(ids[1], plain, 204);
    assert.equal(votes.length, 6);
    assert.deepEqual(errors, []);
    console.log("Lumi IM passed with per-reply feedback, retry and conflict handling, replay, fork and account isolation.");
  } finally {
    await browser.close();
  }
}
main().catch(error => { console.error(error); process.exitCode = 1; });
