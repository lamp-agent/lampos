// Both modes use the authenticated workbench and create a fresh private Agent.
// --live also uses the actual BFF for governance and A2A discovery.
const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");
const { spawn } = require("node:child_process");
const { once } = require("node:events");
const { setTimeout: delay } = require("node:timers/promises");
const path = require("node:path");
const { chromium } = require(process.env.LAMP_UI_PLAYWRIGHT || "playwright");

async function main() {
  const origin = new URL(process.env.LAMP_WORKBENCH_TEST_URL || "http://127.0.0.1:3000");
  assert(["localhost", "127.0.0.1", "[::1]"].includes(origin.hostname));
  const live = process.argv.includes("--live");
  let web, browser;
  try {
    if (process.argv.includes("--start-web")) {
      assert(origin.protocol === "http:" && origin.port);
      web = spawn(process.execPath, [require.resolve("next/dist/bin/next"), "start", "--hostname", origin.hostname, "--port", origin.port],
        { cwd: path.resolve(__dirname, ".."), windowsHide: true, stdio: "inherit" });
      let ready = false;
      for (let i = 0; i < 100 && web.exitCode === null; i++) {
        try { if ((await fetch(origin)).ok) { ready = true; break; } } catch {}
        await delay(100);
      }
      assert(ready, "Workbench startup failed");
    }
    browser = await chromium.launch({ channel: process.env.LAMP_UI_BROWSER_CHANNEL || "chrome" });
    const page = await browser.newPage({ viewport: { width: 1360, height: 900 } });
    // Exercise the real copy buttons without replacing the operator's clipboard.
    await page.addInitScript(() => {
      Object.defineProperty(navigator, "clipboard", { value: { writeText: async text => { window.copied = text; } } });
    });
    const agent = "connect-" + randomUUID().slice(0, 8);
    const base = "/bff/v1/agents/" + agent + "/interop";
    const publicOrigin = "https://gateway.example";
    const button = name => page.getByRole("button", { name, exact: true });
    const panel = page.getByRole("region", { name: "Interop & Ecosystem Connect" });
    const toggle = name => panel.getByRole("switch", { name, exact: true });
    const errors = [];
    let cardReads = 0, writes = 0, badCard = false;
    page.on("pageerror", e => errors.push(e.name));
    page.on("request", r => {
      const url = new URL(r.url());
      if (!url.pathname.startsWith(base)) return;
      assert.equal(url.origin, origin.origin);
      assert.equal(url.search, "");
      assert(r.headers().authorization?.startsWith("Bearer "), "missing workspace authorization");
      if (url.pathname === base + "/card") cardReads++;
      if (r.method() === "PUT") writes++;
    });
    let config = { mcp_server_enabled: false, a2a_enabled: false, rate_limit_rpm: 60,
      external_caller_trust_level: "UNTRUSTED_EXTERNAL", exposed_skills_summary: [], prompts: [] };
    if (!live) await page.route(url => url.pathname === base || url.pathname === base + "/card", async route => {
      const req = route.request(), target = new URL(req.url()).pathname;
      if (target === base + "/card") {
        assert.equal(req.method(), "GET");
        assert(config.a2a_enabled);
        return route.fulfill({ json: {
          name: "Report reviewer", description: "Inspect reports", version: "1",
          url: publicOrigin + "/a2a/v1/agents/" + (badCard ? "other-agent" : agent),
          authentication: { schemes: ["Bearer", "ApiKey"], credentials: "DO-NOT-COPY" },
          capabilities: { streaming: true, pushNotifications: false, stateTransitionHistory: true },
          defaultInputModes: ["text/plain"], defaultOutputModes: ["text/plain"],
          skills: [{ id: "review", name: "Review", description: config.exposed_skills_summary[0] }],
        } });
      }
      assert.equal(target, base);
      if (req.method() === "PUT") {
        if (writes === 1) return route.fulfill({ status: 503, json: { error: "DO-NOT-COPY" } });
        config = req.postDataJSON();
      }
      return route.fulfill({ json: config, headers: { "X-Lamp-Interop-Origin": publicOrigin } });
    });

    await page.goto(origin.href);
    await page.getByLabel("Workspace handle").fill("connect-" + randomUUID());
    await button("Enter workspace").click();
    await button("Agent Hub").click();
    await page.getByText("Personal Dot", { exact: true }).first().waitFor();
    assert.equal(await button("Connect").count(), 0);
    await button("Create an agent").click();
    await page.getByLabel("Agent ID", { exact: true }).fill(agent);
    await page.getByLabel("Visibility", { exact: true }).selectOption("PRIVATE");
    await page.getByLabel("System prompt", { exact: true }).fill("Review project notes. Private blueprint test marker.");
    await button("Create agent").click();
    await button("Connect").click();
    await toggle("MCP Server").waitFor();
    for (const name of ["MCP Server", "A2A Endpoint"]) {
      assert.equal(await toggle(name).getAttribute("aria-checked"), "false");
      await toggle(name).click();
    }
    assert.equal(await panel.getByLabel("External caller trust").inputValue(), "UNTRUSTED_EXTERNAL");
    await panel.getByLabel("Requests per minute").fill("90");
    await panel.getByText("Published skills and starter prompts", { exact: true }).click();
    await panel.getByLabel("Skill summaries").fill("Inspect notes\nInspect notes");
    await button("Add prompt").click();
    await panel.getByLabel("Name", { exact: true }).fill("review-notes");
    await panel.getByLabel("Description", { exact: true }).fill("Review a notebook");
    await panel.getByLabel("Template", { exact: true }).fill("Read the notes and list open questions.");
    await button("Save connections").click();
    await panel.getByText("Remove duplicate skill summaries.").waitFor();
    assert.equal(writes, 0);
    await panel.getByLabel("Skill summaries").fill("Inspect notes");
    if (!live) {
      await button("Save connections").click();
      await panel.getByText(/Could not confirm/).waitFor();
      assert(!(await panel.innerText()).includes("DO-NOT-COPY"));
    }
    assert.equal(cardReads, 0);
    assert.equal(await panel.locator("pre").count(), 0);
    const put = () => page.waitForResponse(r => new URL(r.url()).pathname === base && r.request().method() === "PUT");
    const saving = put();
    await button("Save connections").click();
    const saved = await saving;
    assert(saved.ok(), "saving connections HTTP " + saved.status());
    const body = saved.request().postDataJSON();
    assert.deepEqual(body, { mcp_server_enabled: true, a2a_enabled: true, external_caller_trust_level: "UNTRUSTED_EXTERNAL",
      rate_limit_rpm: 90, exposed_skills_summary: ["Inspect notes"],
      prompts: [{ name: "review-notes", description: "Review a notebook", template: "Read the notes and list open questions." }] });
    await panel.getByText("Connections saved", { exact: true }).waitFor();
    const expectedOrigin = new URL(saved.headers()["x-lamp-interop-origin"] || origin.origin).origin;
    if (!live) assert.equal(expectedOrigin, publicOrigin);
    async function copy(label) {
      await page.evaluate(() => { window.copied = ""; });
      await button("Copy " + label).click();
      await page.waitForFunction(() => Boolean(window.copied));
      const json = await page.evaluate(() => window.copied);
      assert(!json.includes("DO-NOT-COPY") && !json.includes("Private blueprint test marker"));
      return JSON.parse(json);
    }
    for (const [client, filename, token] of [
      ["Cursor", ".cursor/mcp.json", "${env:LAMP_ACCESS_TOKEN}"],
      ["Claude Code", ".mcp.json", "${LAMP_ACCESS_TOKEN}"],
    ]) {
      await button(client).click();
      const snippet = await copy(filename);
      const server = snippet.mcpServers["lamp-" + agent];
      assert.equal(server.url, expectedOrigin + "/mcp/v1/agents/" + agent);
      assert(server.headers.Authorization === "Bearer " + token, "expected a client environment reference");
      if (client === "Claude Code") assert.equal(server.type, "http");
    }
    const card = await copy("agent.json");
    assert.equal(new URL(card.url, expectedOrigin).href, expectedOrigin + "/a2a/v1/agents/" + agent);
    assert(card.capabilities.streaming && card.authentication.schemes.includes("Bearer"));
    if (!live) {
      assert.equal(card.skills[0].description, "Inspect notes");
      badCard = true;
      await button("Refresh card").click();
      await panel.getByText(/Could not load this agent/).waitFor();
      assert.equal(await button("Copy agent.json").count(), 0);
      badCard = false;
      await button("Refresh card").click();
      await button("Copy agent.json").waitFor();
    }
    await button("Blueprint").click();
    await button("Connect").click();
    await button("Copy agent.json").waitFor();
    assert.equal(await panel.getByLabel("Requests per minute").inputValue(), "90");
    await page.setViewportSize({ width: 390, height: 844 });
    assert(await panel.evaluate(el => el.scrollWidth <= el.clientWidth));
    assert(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth));
    const reads = cardReads;
    for (const name of ["MCP Server", "A2A Endpoint"]) await toggle(name).click();
    const disabling = put();
    await button("Save connections").click();
    const disabled = await disabling;
    assert(disabled.ok(), "disabling connections HTTP " + disabled.status());
    assert.deepEqual(disabled.request().postDataJSON(), { ...body, mcp_server_enabled: false, a2a_enabled: false });
    await panel.getByText("Connections saved", { exact: true }).waitFor();
    assert.equal(cardReads, reads);
    assert.equal(await panel.locator("pre").count(), 0);
    assert.deepEqual(errors, []);
    console.log("Agent Connect passed (" + (live ? "live BFF" : "governance fixtures") + ", two IDEs, A2A, mobile).");
  } finally {
    try { await browser?.close(); }
    finally { if (web && web.exitCode === null) { const done = once(web, "close"); web.kill(); await done; } }
  }
}
main().catch(e => { console.error(e); process.exitCode = 1; });
