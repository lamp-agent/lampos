// Exercise the workbench and an actual loopback lampd. For a separate
// disposable server, point LAMP_MEMORY_BFF_URL at its origin.
const assert = require("node:assert/strict");
const { createHash, randomUUID } = require("node:crypto");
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
    const digest = createHash("sha256").update(fact).digest("hex");
    async function attach(type, title, label, fields = {}) {
      await button("Attach evidence").click();
      const dialog = page.getByRole("dialog", { name: "Attach evidence" });
      await dialog.getByLabel("Source type").selectOption(type);
      await dialog.getByLabel("Source title").fill(title);
      await dialog.getByLabel("Source URI").fill("artifact://aurora/" + type);
      if (type === "document_page") {
        await dialog.getByLabel("Quote").fill("Indigo is the primary color.");
        await dialog.getByLabel("Or calculate the hash").setInputFiles({
          name: "notes.txt", mimeType: "text/plain", buffer: Buffer.from(fact),
        });
      } else {
        await dialog.getByLabel("SHA-256 hash").fill(digest);
      }
      for (const [name, value] of Object.entries(fields)) await dialog.getByLabel(name).fill(value);
      if (type === "image_region") {
        await dialog.getByLabel("Width (%)").fill("100");
        await button("Attach source").click();
        await dialog.getByText("Keep the selected region inside the image.").waitFor();
        await dialog.getByLabel("Width (%)").fill(fields["Width (%)"]);
      } else if (type === "audio_video_span") {
        await dialog.getByLabel("End (seconds)").fill("1");
        await button("Attach source").click();
        await dialog.getByText("Choose an end time after the start.").waitFor();
        await dialog.getByLabel("End (seconds)").fill(fields["End (seconds)"]);
      }
      await button("Attach source").click();
      await button(title + " · " + label).waitFor();
      await results.getByText("artifact://aurora/" + type, { exact: true }).waitFor();
      await results.getByText(digest, { exact: true }).waitFor();
    }
    await results.getByText("Your memory bank is empty").waitFor();
    for (let index = 0; index < 2; index++) {
      await button("Add Memory").click();
      await page.getByLabel("Memory text").fill(fact);
      await button("Add Memory").click();
      await matching.nth(index).waitFor();
      if (index === 0) await attach("document_page", "Design notes", "Page 8", { "Page number": "8" });
    }
    await button("Run Consolidation").click();
    await page.getByText("1 memory consolidated.", { exact: true }).waitFor();
    await current.waitFor();
    assert.equal(await matching.count(), 1);
    assert.equal(await merged.count(), 0);
    await button("1 source").click();
    await button("Design notes · Page 8").click();
    await results.getByText("Indigo is the primary color.").waitFor();
    await attach("image_region", "Palette", "40% × 25%", {
      "Left (%)": "10", "Top (%)": "12.5", "Width (%)": "40", "Height (%)": "25",
    });
    await results.getByText(/Left 10% · Top 12.5%/).waitFor();
    await attach("audio_video_span", "Interview", "0:02.125–1:15", { "Start (seconds)": "2.125", "End (seconds)": "75" });
    await attach("artifact_chunk", "Brief", digest.slice(0, 8));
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
    await button("4 sources").click();
    await button("Interview · 0:02.125–1:15").click();
    await results.getByText("artifact://aurora/audio_video_span").waitFor();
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
    console.log("Memory search, evidence, consolidation, local dates, DST, history, mobile layout and deletion passed");
  } catch (err) {
    console.error("Workbench alerts", await page.getByRole("alert").allTextContents());
    throw err;
  } finally {
    await browser.close();
  }
}

main().catch(error => { console.error(error); process.exitCode = 1; });
