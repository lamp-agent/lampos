// Run with --live for a fresh private Agent on a local lampd instance.
const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");
const { spawn } = require("node:child_process");
const { once } = require("node:events");
const { setTimeout: delay } = require("node:timers/promises");
const { chromium } = require(process.env.LAMP_UI_PLAYWRIGHT || "playwright");

const agent = "studio-" + randomUUID().slice(0, 8);
const json = JSON.stringify({ id: "demo", version: "1.0.0", triggers: [{ source: "github", transform: "({event: input.action})" }] });
const yaml = "id: demo\nversion: 1.0.0\ntriggers:\n  - source: github\n    transform: '({event: input.action})'\n";

async function fixture(page) {
  const session = { id: "primary", agent_id: "dot-default", agent_version: 1, dot_id: "dot", kind: "PRIMARY_DOT", status: "ACTIVE" };
  const dot = { agent_id: session.agent_id, latest_version: 1, archetype: "COMPANION", status: "ACTIVE", visibility: "SYSTEM" };
  const owned = { ...dot, agent_id: agent, owner_user_id: "owner", visibility: "PRIVATE" };
  const plugins = [
    ["provider", "provider.chat"], ["sandbox_driver", "driver.mock"], ["harness_middleware", "middleware.taint_ifc"],
    ["harness_middleware", "middleware.speculative_cache"], ["tool_and_pack", "tools.go"],
    ["trigger_adapter", "scheduler.webhook"], ["bff_enricher", "cards.order"],
  ].map(([kind, id]) => ({ kind, id, version: "1.0.0", config_schema: { type: "object", title: "schema-" + id },
    health: id === "cards.order" ? "unhealthy" : "healthy", timeout_ms: 100, failure_policy: "fail_closed" }));
  plugins.push({ ...plugins[0], version: "1.1.0" }); // Two replicas during a rolling deployment.
  const servers = [
    { id: "github", name: "GitHub", category: "development", transport: "streamable_http", description: "Work with repositories.", required_env: ["GITHUB_TOKEN"], installed: false, can_activate: true, status: "available" },
    { id: "slack", name: "Slack", category: "communication", transport: "stdio", description: "Search messages.", required_env: [], installed: false, can_activate: false, status: "available" },
    { id: "notion", name: "Notion", category: "productivity", transport: "streamable_http", description: "Find pages.", required_env: [], installed: false, can_activate: true, status: "needs_oauth", oauth_provider: "mcp.notion", oauth_scopes: ["pages:read"] },
  ];
  const delegatedID = randomUUID();
  await page.context().route("https://mcp-oauth.invalid/consent", route => {
    Object.assign(servers[2], { status: "available", oauth_connection_id: delegatedID });
    return route.fulfill({ status: 200, contentType: "text/html", body: "<title>Consent</title>" });
  });
  const state = { extensions: [], revoke: false, invalid: false, writes: 0 };
  await page.route("**/bff/v1/**", async route => {
    const req = route.request(), u = new URL(req.url()), path = u.pathname.slice("/bff/v1".length);
    const reply = (data, status = 200) => route.fulfill({ json: data, status });
    if (path === "/auth/passwordless") return reply({ access_token: "test", refresh_token: "test-refresh" });
    if (path === "/me") return reply({ user: { id: "owner", tenant_id: "org" }, dot: { id: "dot" }, primary_session: session });
    if (path === "/agents") return reply([dot, owned]);
    if (path === "/connectors") return reply({ configured_providers: [], connections: [] });
    if (path === "/connectors/mcp.notion/authorize") {
      assert.equal(req.method(), "POST");
      assert.deepEqual(req.postDataJSON(), { account_label: "" });
      return reply({ authorize_url: "https://mcp-oauth.invalid/consent" });
    }
    if (path === "/connectors/" + delegatedID) {
      assert.equal(req.method(), "DELETE");
      delete servers[2].oauth_connection_id;
      servers[2].status = "needs_oauth";
      return route.fulfill({ status: 204 });
    }
    if (path === "/mcp/catalog") {
      assert.equal(req.headers().authorization, "Bearer test");
      return reply({ servers });
    }
    if (path === "/mcp/catalog/github/install") {
      assert.equal(req.headers().authorization, "Bearer test");
      if (req.method() === "DELETE") {
        assert(servers[0].registered);
        Object.assign(servers[0], { installed: false, registered: false, status: "available", agent_ids: [] });
        return route.fulfill({ status: 204 });
      }
      assert.equal(req.method(), "POST");
      assert.deepEqual(req.postDataJSON(), { activate: true, agent_ids: [agent] });
      assert(!servers[0].installed);
      Object.assign(servers[0], { registered: true, installed: true, status: "policy_ready", agent_ids: [agent] });
      return reply(servers[0]);
    }
    if (path.startsWith("/agents/")) {
      const definition = path.endsWith(agent) ? owned : dot;
      return reply({ definition, version: { agent_id: definition.agent_id, version: 1, harness_defaults: { max_recent_turns: 10 },
        tool_policy: { always_loaded_tools: [], allowed_tools: [], allowed_mcp_servers: [] }, mounted_skills: [], handoff_agent_ids: [] } });
    }
    if (path === "/sessions/primary") return reply(session);
    if (path.endsWith("/snapshot")) return reply({ events: [], after_seq: 0, cursor: 0, more: false });
    if (path.endsWith("/stream")) return route.fulfill({ status: 200, contentType: "text/event-stream", body: ": ready\n\n" });
    if (!path.startsWith("/plugins")) return reply([]);
    assert.equal(req.headers().authorization, "Bearer test");
    if (req.method() === "GET") {
      assert.equal(path, "/plugins");
      if (u.search === "") return reply({ plugins, extensions: [] });
      assert.equal(u.search, "?agent_id=" + agent);
      if (state.revoke) return reply({ error: "PRIVATE" }, 403);
      if (state.invalid) return reply({ plugins, extensions: [{ id: "../elsewhere", version: "1.0.0" }] });
      return reply({ plugins, extensions: state.extensions });
    }
    assert.equal(u.search, "?agent_id=" + agent);
    state.writes++;
    if (req.method() === "DELETE") {
      assert.equal(path, "/plugins/demo");
      state.extensions = [];
      return route.fulfill({ status: 204 });
    }
    assert.equal(path, "/plugins/install");
    assert.equal(req.method(), "POST");
    if (req.postData() === "invalid") return reply({ error: "PRIVATE" }, 422);
    assert([json, yaml].includes(req.postData()));
    assert.equal(req.headers()["content-type"], req.postData() === json ? "application/json" : "application/yaml");
    state.extensions = [{ id: "demo", version: "1.0.0", triggers: ["github"] }];
    return reply({ id: "demo" });
  });
  return state;
}

async function main() {
  const origin = new URL(process.env.LAMP_WORKBENCH_TEST_URL || "http://127.0.0.1:3000");
  assert(["localhost", "127.0.0.1", "[::1]"].includes(origin.hostname));
  const live = process.argv.includes("--live");
  let browser, web;
  try {
    if (process.argv.includes("--start-web")) {
      assert(origin.protocol === "http:" && origin.port);
      web = spawn(process.execPath, [require.resolve("next/dist/bin/next"), "start", "--hostname", origin.hostname, "--port", origin.port],
        { cwd: require("node:path").resolve(__dirname, ".."), windowsHide: true, stdio: "inherit" });
      let ready = false;
      for (let i = 0; i < 100 && web.exitCode === null; i++) {
        try { if ((await fetch(origin)).ok) { ready = true; break; } } catch {}
        await delay(100);
      }
      assert(ready, "Workbench startup failed");
    }
    browser = await chromium.launch({ channel: process.env.LAMP_UI_BROWSER_CHANNEL || "chrome" });
    const page = await browser.newPage({ viewport: { width: 1360, height: 900 } });
    page.setDefaultTimeout(8000);
    const errors = [];
    page.on("pageerror", e => errors.push(e.name));
    const state = live ? null : await fixture(page);
    const button = name => page.getByRole("button", { name, exact: true });
    const panel = page.getByRole("region", { name: "Plugin & Middleware Inspector" });
    await page.goto(origin.href);
    await page.getByLabel("Workspace handle").fill("plugins-" + randomUUID());
    await button("Enter workspace").click();
    if (!live) {
      await button("Connections").click();
      await page.getByRole("tab", { name: "Plugins & MCP" }).click();
      await button("Enable GitHub for selected agents").waitFor();
      await page.getByLabel("Category", { exact: true }).selectOption("development");
      assert.equal(await button("Save Slack").count(), 0);
      const github = page.getByRole("article").filter({ has: page.getByRole("heading", { name: "GitHub", exact: true }) });
      await github.getByText("GITHUB_TOKEN").waitFor();
      await github.getByRole("checkbox").nth(1).check();
      await button("Enable GitHub for selected agents").click();
      await github.getByText("Policy enabled", { exact: true }).waitFor();
      await button("Remove GitHub registration").click();
      await github.getByText("Available", { exact: true }).waitFor();
      assert.equal(await github.getByRole("checkbox").nth(1).isChecked(), false);
      await page.getByLabel("Category", { exact: true }).selectOption("");
      await button("Save Slack").waitFor();
      await page.getByText("pages:read", { exact: true }).waitFor();
      assert.equal(await button("Enable Notion for selected agents").count(), 0);
      const next = page.waitForEvent("popup");
      await button("Connect Notion MCP").click();
      const popup = await next;
      await popup.waitForURL("https://mcp-oauth.invalid/consent");
      await popup.close();
      await page.evaluate(() => window.dispatchEvent(new Event("focus")));
      await button("Enable Notion for selected agents").waitFor();
      await button("Revoke Notion MCP").click();
      await button("Connect Notion MCP").waitFor();
      assert.equal(await button("Enable Notion for selected agents").count(), 0);
    }
    await button("Agent Hub").click();
    await button("Plugins").click();
    await panel.getByLabel("Extension slot").waitFor();
    assert.equal(await button("Install extension").count(), 0);
    if (live) {
      await button("Create an agent").click();
      await page.getByLabel("Agent ID", { exact: true }).fill(agent);
      await page.getByLabel("Visibility", { exact: true }).selectOption("PRIVATE");
      await page.getByLabel("System prompt", { exact: true }).fill("Review project notes.");
      await button("Create agent").click();
    } else {
      await page.getByRole("region", { name: "Agent catalog" }).getByRole("button", { name: /Studio / }).click();
    }
    await button("Plugins").click();
    await button("Install extension").waitFor();
    assert.equal(await panel.getByLabel("Extension slot").locator("option").count(), 7);
    if (process.argv.includes("--screenshots")) {
      await page.screenshot({ path: "output/playwright/plugin-inspector.png" });
    }
    if (!live) {
      await panel.getByText(/1 unhealthy/).waitFor();
      assert.equal(await panel.getByText("provider.chat", { exact: true }).count(), 2);
    }
    await panel.getByLabel("Extension slot").selectOption("harness_middleware");
    await panel.getByText("middleware.taint_ifc", { exact: true }).click();
    await panel.locator("details[open]").getByText("Before tool execution", { exact: true }).waitFor();
    await panel.getByText("Locked", { exact: true }).first().waitFor();
    await panel.getByText("Optional", { exact: true }).first().waitFor();
    if (!live) await panel.getByText(/schema-middleware.taint_ifc/).waitFor();
    await panel.getByLabel("Find a plugin").fill("Taint");
    assert.equal(await panel.locator("summary").count(), 1);
    await button("Install extension").click();
    const manifest = panel.getByLabel("Extension manifest");
    await manifest.fill("discard my draft");
    await button("Platform").click();
    await panel.getByLabel("Extension slot").waitFor();
    assert.equal(await button("Install extension").count(), 0);
    await button("This agent").click();
    for (const source of [yaml, json]) {
      await button("Install extension").click();
      assert.equal(await manifest.inputValue(), "");
      const submit = button("Install on " + agent);
      assert(await submit.isDisabled());
      if (!live && source === yaml) {
        await manifest.fill("界".repeat(88000));
        assert(await submit.isDisabled());
        await manifest.fill("invalid");
        await submit.click();
        await panel.getByRole("alert").waitFor();
        assert(!(await panel.innerText()).includes("PRIVATE"));
      }
      await manifest.fill(source);
      await submit.click();
      await panel.getByText("Extension installed.").waitFor();
      await panel.getByText("Triggers · github").waitFor();
      if (live) {
        await panel.getByLabel("Extension slot").selectOption("trigger_adapter");
        const binding = panel.locator("summary").filter({ hasText: "extension.demo/" });
        await binding.getByText("installed", { exact: true }).waitFor();
        await binding.click();
        await panel.getByText(/This binding is installed/).waitFor();
      }
      await button("Remove demo").click();
      await panel.getByRole("button", { name: "Cancel" }).click();
      await button("Remove demo").click();
      await page.setViewportSize({ width: 390, height: 844 });
      if (process.argv.includes("--screenshots") && source === yaml) {
        await button("Confirm removal").scrollIntoViewIfNeeded();
        await page.screenshot({ path: "output/playwright/plugin-mobile.png" });
      }
      assert(await panel.evaluate(el => el.scrollWidth <= el.clientWidth));
      assert(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth));
      await button("Confirm removal").click();
      await panel.getByText("Extension removed.").waitFor();
      assert.equal(await panel.locator("summary").filter({ hasText: "extension.demo/" }).count(), 0);
      await panel.getByText("No packages installed in this scope.").waitFor();
    }
    if (state) {
      assert.equal(state.writes, 5);
      for (const key of ["revoke", "invalid"]) {
        state[key] = true;
        await panel.getByRole("button", { name: "Refresh" }).click();
        await panel.getByRole("alert").waitFor();
        assert(!(await panel.innerText()).includes("PRIVATE"));
        assert.equal(await button("Install extension").count(), 0);
        state[key] = false;
        await panel.getByRole("button", { name: "Refresh" }).click();
        await button("Install extension").waitFor();
      }
    }
    assert.deepEqual(errors, []);
    console.log("Plugin Inspector passed (" + (live ? "live BFF" : "fixtures") + ", middleware, scope, YAML, JSON, mobile).");
  } finally {
    try { await browser?.close(); }
    finally { if (web && web.exitCode === null) { const done = once(web, "close"); web.kill(); await done; } }
  }
}

main().catch(e => { console.error(e); process.exitCode = 1; });
