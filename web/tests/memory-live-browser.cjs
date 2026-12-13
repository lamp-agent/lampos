// Exercise the workbench and an actual loopback lampd. For a separate
// disposable server, point LAMP_MEMORY_BFF_URL at its origin.
const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");
const { chromium } = require(process.env.LAMP_UI_PLAYWRIGHT || "playwright");

function loopback(value) {
  const url = new URL(value);
  assert(["localhost", "127.0.0.1", "[::1]"].includes(url.hostname));
  return url;
}

async function main() {
  const origin = loopback(process.env.LAMP_WORKBENCH_TEST_URL || "http://127.0.0.1:3000");
  const browser = await chromium.launch({ channel: process.env.LAMP_UI_BROWSER_CHANNEL || "chrome" });
  const page = await browser.newPage({ timezoneId: "America/New_York", viewport: { width: 1440, height: 980 } });
  page.setDefaultTimeout(15000);
  const button = name => page.getByRole("button", { name, exact: true });
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  try {
    if (process.env.LAMP_MEMORY_BFF_URL) {
      const upstream = loopback(process.env.LAMP_MEMORY_BFF_URL);
      await page.route(origin.origin + "/bff/v1/**", route => {
        const target = new URL(route.request().url());
        target.host = upstream.host;
        return route.continue({ url: target.href });
      });
    }
    await page.goto(origin.href);
    await page.getByLabel("Workspace handle").fill("memory-" + randomUUID());
    await button("Enter workspace").click();
    await button("Memory Studio").click();
    const profile = page.getByLabel("Profile scope");
    const identity = page.getByRole("textbox", { name: "Identity" });
    await identity.fill("Owner persona");
    await button("Save profile").click();
    await page.getByText("Core profile saved.", { exact: true }).waitFor();
    await profile.selectOption("dot-default");
    assert.equal(await identity.inputValue(), "");
    await profile.selectOption("");
    assert.equal(await identity.inputValue(), "Owner persona");
    const results = page.getByRole("region", { name: "Memory results" });
    const search = page.getByLabel("Search memories");
    const current = results.getByText("Current", { exact: true });
    const merged = results.getByText("Merged", { exact: true });
    const history = page.getByLabel("Include superseded memories");
    const fact = "Project Aurora • 靛蓝色";
    const matching = results.getByText(fact, { exact: true });
    await results.getByText("Your memory bank is empty").waitFor();
    for (let index = 0; index < 2; index++) {
      await button("Add Memory").click();
      await page.getByLabel("Memory text").fill(fact);
      await button("Add Memory").click();
      await matching.nth(index).waitFor();
    }
    await button("Run Consolidation").click();
    await page.getByText("1 memory consolidated.", { exact: true }).waitFor();
    await current.waitFor();
    assert.equal(await matching.count(), 1);
    assert.equal(await merged.count(), 0);
    await search.fill("unrelated");
    await results.getByText("No matching memories").waitFor();
    await search.fill("靛蓝");
    await current.waitFor();
    await history.check();
    await merged.waitFor();
    await results.getByText(/^Superseded /).waitFor();
    assert.equal(await matching.count(), 2);
    assert.equal(await button("Delete").count(), 1);
    await button("Today").click();
    await page.getByLabel("Start date").waitFor();
    await merged.waitFor();

    // The New York spring change makes this calendar day 23 hours long.
    await button("Custom").click();
    await page.getByLabel("Start date").fill("2024-03-10");
    const searchResponse = page.waitForResponse(res => {
      const url = new URL(res.url());
      return url.pathname === "/bff/v1/memory/items" && url.searchParams.get("until") === "2024-03-11T04:00:00.000Z";
    });
    await page.getByLabel("End date").fill("2024-03-10");
    const response = await searchResponse;
    assert.equal(response.status(), 200);
    const params = new URL(response.url()).searchParams;
    assert.equal(params.get("from"), "2024-03-10T05:00:00.000Z");
    assert.equal(params.get("axis"), "recorded");
    assert.equal(params.get("history"), "true");
    assert.equal(params.get("q"), "靛蓝");
    await results.getByText("No matching memories").waitFor();
    await page.getByLabel("End date").fill("2024-03-09");
    await page.getByText("End date must be on or after the start date.").waitFor();
    await button("Last 7 days").click();
    await page.getByLabel("Time field").selectOption("valid");
    await merged.waitFor();
    if (process.env.LAMP_MEMORY_SCREENSHOT) {
      await page.getByRole("region", { name: "Memory Bank", exact: true }).screenshot({ path: process.env.LAMP_MEMORY_SCREENSHOT });
    }
    await page.setViewportSize({ width: 390, height: 844 });
    await merged.scrollIntoViewIfNeeded();
    assert.equal(await page.locator(".memory-time").evaluate(el => el.scrollWidth <= el.clientWidth + 1), true);
    assert.equal(await results.evaluate(el => el.scrollWidth <= el.clientWidth + 1), true);
    await button("Delete").click();
    await button("Cancel").click();
    await current.waitFor();
    await button("Delete").click();
    await button("Delete memory").click();
    await results.getByText("No matching memories").waitFor();
    await button("Any time").click();
    await search.clear();
    await button("All").click();
    await results.getByText("Your memory bank is empty").waitFor();
    assert.equal(await history.isChecked(), true);
    assert.equal(await matching.count(), 0);
    assert.deepEqual(errors, []);
    console.log("Memory search, local dates, DST, history, mobile layout and deletion passed");
  } catch (err) {
    console.error("Workbench alerts", await page.getByRole("alert").allTextContents());
    throw err;
  } finally {
    await browser.close();
  }
}

main().catch(error => { console.error(error); process.exitCode = 1; });
