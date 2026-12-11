// Run against a production build to exercise the registered service worker.
const assert = require("node:assert/strict");
const { chromium } = require(process.env.LAMP_UI_PLAYWRIGHT || "playwright");

async function main() {
  const url = new URL(process.env.LAMP_WORKBENCH_TEST_URL || "http://127.0.0.1:3000");
  const browser = await chromium.launch({ channel: process.env.LAMP_UI_BROWSER_CHANNEL || "chrome" });
  try {
    const context = await browser.newContext();
    const page = await context.newPage();
    await page.goto(url.origin);
    assert.equal(await page.locator('link[rel="manifest"]').getAttribute("href"), "/manifest.json");
    await page.waitForFunction(() => Boolean(navigator.serviceWorker.controller));
    assert((await page.reload()).fromServiceWorker());

    await context.route("**/bff/v1/pwa-test", route => route.fulfill({ body: "private fixture" }));
    for (const [path, headers] of [
      ["/bff/v1/pwa-test", {}],
      ["/icon.svg", { Authorization: "Bearer test" }],
      ["/icon.svg?token=test", {}],
    ]) {
      const observed = page.waitForResponse(r => r.url() === new URL(path, url).href);
      await page.evaluate(([path, headers]) => fetch(path, { headers }), [path, headers]);
      assert.equal((await observed).fromServiceWorker(), false, path);
    }

    await context.setOffline(true);
    await page.reload();
    await page.getByRole("heading", { name: "LampOS is offline" }).waitFor();
    const keys = await page.evaluate(async () => {
      const [name] = (await caches.keys()).filter(key => key.startsWith("lampos-pwa-shell-"));
      return (await (await caches.open(name)).keys()).map(request => new URL(request.url).pathname);
    });
    assert.deepEqual(keys.sort(), ["/icon-192.png", "/icon-512.png", "/icon.svg", "/manifest.json", "/offline.html"]);
    console.log("PWA browser checks passed");
  } finally {
    await browser.close();
  }
}

main().catch(error => { console.error(error); process.exitCode = 1; });
