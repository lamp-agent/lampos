// Run with a fresh local lamp.loopback.yaml or via personal_launcher.py --browser.
// No mocked gateway, provider keys, camera or microphone.
const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");
const { chromium } = require(process.env.LAMP_UI_PLAYWRIGHT || "playwright");

async function main() {
  const personal = process.argv.includes("--personal");
  const origin = new URL(process.env.LAMP_WORKBENCH_TEST_URL || "http://127.0.0.1:3000");
  assert(["localhost", "127.0.0.1", "[::1]"].includes(origin.hostname));
  const browser = await chromium.launch({ channel: process.env.LAMP_UI_BROWSER_CHANNEL || "chrome" });
  const errors = [];
  try {
    const page = await browser.newPage({ viewport: { width: 1380, height: 880 } });
    page.setDefaultTimeout(15000);
    page.on("pageerror", e => errors.push(e.message));
    const button = name => page.getByRole("button", { name, exact: true });
    const motion = page.locator(".lumi-field:not([data-motion=loading])");
    await page.goto(origin.origin);
    await motion.waitFor();
    const renders = await motion.getAttribute("data-motion") === "playing";
    if (renders) await button("Pause Lumi animation").click();
    await page.getByLabel("Workspace handle").fill(personal ? "personal" : "launch-" + randomUUID());
    if (personal) {
      assert.equal(new URL(page.url()).origin, origin.origin);
      await page.getByText("Add bootstrap token", { exact: true }).click();
      const ticket = require("node:fs").readFileSync(0, "utf8").trim();
      assert(/^[0-9a-f]{64}$/.test(ticket), "Expected a disposable Personal ticket on stdin");
      try {
        await page.getByLabel("Bootstrap token", { exact: true }).fill(ticket);
      } catch {
        throw new Error("Cannot fill the Personal bootstrap field");
      }
    }
    await button("Enter workspace").click();
    await button("Prepare demo").waitFor();
    if (renders) {
      await page.locator(".lumi-field[data-motion=paused]").waitFor();
      await button("Play Lumi animation").click();
    }
    for (const width of [320, 375, 430, 768, 1380]) {
      await page.setViewportSize({ width, height: width < 430 ? 720 : 880 });
      const fits = await page.locator(".stage-header").evaluate(el => {
        const title = el.querySelector("h1");
        return title.clientWidth >= title.scrollWidth && el.scrollWidth <= el.clientWidth;
      });
      assert(fits, "Toolbar should fit at " + width);
    }
    await button("Voice Studio").click();
    await button("Preview voice UI").click();
    const call = page.getByRole("dialog", { name: "Lumi" });
    await call.locator(".lumi-field[data-activity=speaking]").waitFor();
    await call.getByRole("button", { name: "Interrupt" }).click();
    await call.locator(".lumi-field[data-activity=listening]").waitFor();
    await button("End call").click();
    await button("Back to chat").click();
    await button("Prepare demo").click();
    // The composer receives the draft in a React effect after the click.
    await page.locator('button[aria-label="Send message"]:enabled').waitFor();
    assert.equal(await page.getByLabel("Message", { exact: true }).inputValue(), "/demo launch");
    await button("Send message").click();
    await page.getByRole("radio", { name: /Team pilot/ }).check();
    await button("Send answer").click();
    await page.getByText("2 of 2 complete", { exact: true }).first().waitFor();
    await button("Open canvas").first().click();
    const source = page.getByLabel("Canvas source");
    assert.match(await source.inputValue(), /^# Orbit team pilot/);
    await source.fill("# Orbit team pilot\n\nUpdated by the owner.");
    const [saved] = await Promise.all([
      page.waitForResponse(r => r.request().method() === "PUT" && new URL(r.url()).pathname.startsWith("/bff/v1/canvases/")),
      button("Save canvas").click(),
    ]);
    await page.getByText("Saved v2.").waitFor();
    if (personal) {
      const doc = await saved.json();
      assert.equal(doc.current_revision, 2);
      assert(/^[0-9a-f-]{36}$/.test(doc.canvas_id));
      console.log("personal-canvas=" + doc.canvas_id);
    }

    for (const disableGL of [false, true]) {
      const alt = await browser.newPage({ viewport: {width: 375, height: 812}, reducedMotion: "reduce" });
      alt.on("pageerror", e => errors.push(e.message));
      if (disableGL) await alt.addInitScript(() => {
        const get = HTMLCanvasElement.prototype.getContext;
        HTMLCanvasElement.prototype.getContext = function(kind, ...options) {
          return kind === "webgl2" ? null : get.call(this, kind, ...options);
        };
      });
      await alt.goto(origin.origin);
      const state = await alt.locator(".lumi-field:not([data-motion=loading])").getAttribute("data-motion");
      assert(disableGL ? state === "static" : ["static", "paused"].includes(state));
      await alt.getByLabel("Workspace handle").fill("test");
      assert(await alt.getByRole("button", { name: "Enter workspace" }).isEnabled());
      await alt.close();
    }
    assert.deepEqual(errors, []);
    console.log("Lumi mobile layout, motion controls, fallback, call preview and real plan → choice → canvas v2 passed");
  } finally {
    await browser.close();
  }
}
main().catch(error => { console.error(error); process.exitCode = 1; });
