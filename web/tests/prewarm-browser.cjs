// Test production React against the BFF fixture, with a controlled typing clock.
const assert = require("node:assert/strict");
const { chromium } = require(process.env.LAMP_UI_PLAYWRIGHT || "playwright");
const { installFixture, sid } = require("./interactive-browser.cjs");

async function main() {
  const origin = new URL(process.env.LAMP_WORKBENCH_TEST_URL || "http://127.0.0.1:3000");
  assert(["localhost", "127.0.0.1", "[::1]"].includes(origin.hostname));
  const browser = await chromium.launch(process.env.LAMP_UI_BROWSER_EXECUTABLE
    ? { executablePath: process.env.LAMP_UI_BROWSER_EXECUTABLE }
    : { channel: process.env.LAMP_UI_BROWSER_CHANNEL || "chrome" });
  try {
    const page = await browser.newPage();
    page.setDefaultTimeout(8000);
    const ui = await installFixture(page);
    const path = "/bff/v1/sessions/" + sid + "/prewarm";
    const hints = [], errors = [];
    page.on("pageerror", e => errors.push(e.message));
    const input = page.getByRole("textbox", { name: "Message", exact: true });
    const button = name => page.getByRole("button", { name, exact: true });
    const nextHint = () => page.waitForRequest(r => r.url() === origin.origin + path);
    await page.route("**" + path, async route => {
      const req = route.request();
      hints.push(req);
      if (req.postDataJSON().draft_text === "in flight") return;
      await route.fulfill({ status: hints.length === 1 ? 401 : 204 });
    });
    const start = new Date("2026-12-01T12:00:00Z");
    await page.clock.install({ time: start });
    await page.goto(origin.href);
    await page.getByLabel("Workspace handle").fill("reader");
    await button("Enter workspace").click();
    await button("Queue next").waitFor();
    await page.clock.pauseAt(new Date(start.getTime() + 60000));
    const advance = ms => page.clock.fastForward(ms);
    await input.fill("Read");
    await advance(310);
    await input.fill("Read the report");
    await advance(349);
    assert.equal(hints.length, 0);
    const first = nextHint();
    await advance(1);
    const request = await first;
    assert.equal(request.method(), "POST");
    assert.equal(request.headers().authorization, "Bearer fixture");
    assert.equal(request.headers()["cache-control"], "no-store");
    assert.equal(request.headers()["idempotency-key"], undefined);
    assert.deepEqual(request.postDataJSON(), { draft_text: "Read the report", client_timestamp_ms: start.getTime() + 60660 });
    assert.equal((await request.response()).status(), 401);
    assert.equal(await input.inputValue(), "Read the report");
    assert.equal(await page.locator(".composer-wrap").getByRole("alert").count(), 0);
    await input.fill("never sent");
    await input.fill("");
    await advance(400);
    await input.fill("   ");
    await advance(400);
    await input.fill("灯".repeat(2731)); // 8193 UTF-8 bytes
    await advance(400);
    await input.dispatchEvent("compositionstart");
    await input.fill("deng");
    await advance(400);
    assert.equal(hints.length, 1);
    const composed = nextHint();
    await input.fill("灯".repeat(2730) + "ok");
    await input.dispatchEvent("compositionend");
    await advance(350);
    assert.equal(Buffer.byteLength((await composed).postDataJSON().draft_text), 8192);
    assert.equal(ui.log.length, 0, "speculation refreshed credentials or admitted a turn");
    const held = nextHint();
    await input.fill("in flight");
    await advance(350);
    const pending = await held;
    const aborted = page.waitForEvent("requestfailed", r => r === pending);
    await input.fill("send immediately");
    await aborted;
    const submitted = page.waitForResponse(r => r.url().endsWith("/messages"));
    await input.press("Enter");
    assert.equal((await submitted).status(), 202);
    await advance(600);
    assert.equal(hints.length, 3, "submitted text leaked into a later prewarm");
    assert.equal(ui.log.length, 1);
    assert.equal(ui.log[0].body.text, "send immediately");
    assert.deepEqual([...ui.errors, ...errors], []);
    console.log("Composer prewarm browser checks passed");
  } finally { await browser.close(); }
}

main().catch(e => { console.error(e); process.exitCode = 1; });
