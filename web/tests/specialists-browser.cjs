// Run against the workbench in Chrome. --live uses a disposable local lampd.
const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");
const { chromium } = require(process.env.LAMP_UI_PLAYWRIGHT || "playwright");

const research = "sys.deep-researcher", travel = "sys.travel-planner", verifier = "sys.cross-verifier";
const all = [research, verifier, "sys.code-reviewer", travel, "sys.data-analyst"];
const agent = "museum-" + randomUUID().slice(0, 8);
const prompt = "Welcome museum visitors.\nSend questions to the right specialist.\nSummarize the results.";
async function fixture(page) {
  const session = { id: "primary", agent_id: "dot-default", agent_version: 1, dot_id: "dot", kind: "PRIMARY_DOT", status: "ACTIVE" };
  const dot = { agent_id: session.agent_id, latest_version: 1, archetype: "COMPANION", status: "ACTIVE", visibility: "SYSTEM" };
  let owned, version;
  const state = { denied: false, malformed: false, revision: 1 };
  await page.route("**/bff/v1/**", async route => {
    const req = route.request();
    const path = new URL(req.url()).pathname.slice("/bff/v1".length);
    const reply = (data, status = 200) => route.fulfill({ json: data, status });
    if (path === "/auth/passwordless") return reply({ access_token: "mock", refresh_token: "mock-refresh" });
    if (path === "/auth/oidc/providers") return reply({ providers: [] });
    assert.equal(req.headers().authorization, "Bearer mock");
    if (path === "/me") return reply({ user: { id: "owner", tenant_id: "org" }, dot: { id: "dot" }, primary_session: session });
    if (path === "/agents" && req.method() === "POST") {
      const input = req.postDataJSON();
      assert.equal(input.agent_id, agent);
      owned = { agent_id: agent, archetype: input.archetype, latest_version: 1, status: "ACTIVE", visibility: input.visibility, owner_user_id: "owner" };
      version = { ...input.version, agent_id: agent, version: 1 };
      return reply({ definition: owned, version });
    }
    if (path === "/agents") return reply([dot, { ...dot, agent_id: research, visibility: "PUBLIC_PLATFORM",
      owner_user_id: "SYSTEM", archetype: "TASK_SPECIALIST" }, ...(owned ? [owned] : [])]);
    if (path === "/agents/" + agent + "/versions") {
      assert.equal(req.headers()["if-match"], '"' + owned.latest_version + '"');
      owned.latest_version++;
      version = { ...req.postDataJSON(), agent_id: agent, version: owned.latest_version };
      return reply({ definition: owned, version });
    }
    if (path === "/agents/" + agent) return reply({ definition: owned, version });
    if (path === "/agents/dot-default") return reply({ definition: dot, version: { agent_id: "dot-default", version: 1, harness_defaults: {},
      tool_policy: { allowed_tools: [], allowed_mcp_servers: [], always_loaded_tools: [] }, mounted_skills: [], handoff_agent_ids: [] } });
    if (path === "/specialists") {
      if (state.denied) return reply({ error: "denied" }, 403);
      if (state.malformed) return reply({ specialists: [{ agent_id: "a-tenant-agent", version: 1 }] });
      return reply({ specialists: all.map((id, n) => ({
        agent_id: id, version: state.revision, display_name: id.split(".")[1].replaceAll("-", " "), description: "Catalog description for " + id,
        capabilities: ["capability-" + n], skills: ["test-skill"], delegation_contract: { max_summary_tokens: 800 },
        benchmark: n === 4 ? undefined : { version: n === 2 ? 999 : state.revision, cases: 5, passed: n === 1 ? 3 : 5, pass_at_1: n === 1 ? .6 : 1,
          source: n === 1 ? "candidate" : "reference", meets_baseline: n !== 1 },
      })) });
    }
    if (path === "/sessions/primary") return reply(session);
    if (path.endsWith("/snapshot")) return reply({ events: [], after_seq: 0, cursor: 0, more: false });
    if (path.endsWith("/stream")) return route.fulfill({ status: 200, contentType: "text/event-stream", body: ": ready\n\n" });
    return reply([]);
  });
  return state;
}

async function main() {
  const url = new URL(process.env.LAMP_WORKBENCH_TEST_URL || "http://127.0.0.1:3000");
  assert(["localhost", "127.0.0.1", "[::1]"].includes(url.hostname), "Use local fixtures only");
  const live = process.argv.includes("--live");
  const browser = await chromium.launch({ channel: process.env.LAMP_UI_BROWSER_CHANNEL || "chrome" });
  const page = await browser.newPage({ viewport: { width: 1360, height: 900 } });
  const errors = [];
  try {
    page.setDefaultTimeout(12000);
    page.on("pageerror", e => errors.push(e.name));
    const state = live ? null : await fixture(page);
    const btn = name => page.getByRole("button", { name, exact: true });
    const picker = page.getByRole("region", { name: /Mount Official Platform Specialists/ });
    const row = id => picker.getByRole("article", { name: id, exact: true });
    const toggle = id => picker.getByRole("switch", { name: "Mount " + id, exact: true });
    const channel = id => picker.getByRole("combobox", { name: "Version for " + id, exact: true });
    async function save(create) {
      const path = "/bff/v1/agents" + (create ? "" : "/" + agent + "/versions");
      const result = page.waitForResponse(r => new URL(r.url()).pathname === path && r.request().method() === "POST");
      await btn(create ? "Create agent" : "Save blueprint").click();
      const reply = await result;
      assert(reply.ok(), "Blueprint publication returned HTTP " + reply.status());
      const data = reply.request().postDataJSON();
      return (create ? data.version : data).handoff_agent_ids;
    }
    await page.goto(url.href);
    await page.getByLabel("Workspace handle").fill("specialists-" + randomUUID());
    await btn("Enter workspace").click();
    await btn("Agent Hub").click();
    assert.equal(await page.getByRole("region", { name: "Agent catalog" }).getByText(research, { exact: true }).count(), 0);
    const catalogResponse = page.waitForResponse(r => new URL(r.url()).pathname === "/bff/v1/specialists");
    await btn("Create an agent").click();
    await page.getByLabel("Agent ID", { exact: true }).fill(agent);
    await page.getByLabel("System prompt", { exact: true }).fill(prompt);
    for (const id of all) await row(id).waitFor();
    if (live) {
      const response = await catalogResponse;
      assert(response.ok(), "Catalog returned HTTP " + response.status());
      const data = await response.json();
      for (const id of all) {
        const entry = data.specialists.find(item => item.agent_id === id);
        assert(entry?.capabilities?.length, "No capabilities for " + id);
        assert.deepEqual(await row(id).getByRole("listitem").allTextContents(), entry.capabilities);
        const badge = entry.benchmark;
        if (badge && badge.version === entry.version) {
          const rate = new Intl.NumberFormat("en", { style: "percent", maximumFractionDigits: 1 }).format(badge.pass_at_1);
          const label = badge.source === "reference" ? "Offline reference" : "Candidate evaluation";
          await row(id).getByText(label + " · v" + entry.version + " · " + rate + " · " + (badge.meets_baseline ? "Passed" : "Below baseline")).waitFor();
        } else await row(id).getByText("v" + entry.version + " · No benchmark").waitFor();
      }
    } else {
      await catalogResponse;
      await row(research).getByText("capability-0").waitFor();
      await row(research).getByText("Offline reference · v1 · 100% · Passed").waitFor();
      await row(verifier).getByText("Candidate evaluation · v1 · 60% · Below baseline").waitFor();
      await row("sys.code-reviewer").getByText("v1 · No benchmark").waitFor();
      await row("sys.data-analyst").getByText("v1 · No benchmark").waitFor();
    }
    await toggle(research).click();
    await toggle(travel).click();
    const stableVersion = (await channel(travel).locator("option:checked").textContent()).split(" · ")[1];
    await channel(travel).selectOption(stableVersion);
    await toggle(verifier).click();
    const initial = [research, travel + "@" + stableVersion, verifier];
    assert.deepEqual(await save(true), initial);
    await btn("Edit blueprint").click();
    assert.equal(await channel(travel).inputValue(), stableVersion);
    assert.equal(await toggle(research).getAttribute("aria-checked"), "true");
    if (state) {
      state.revision = 2;
      await picker.getByRole("button", { name: "Refresh" }).click();
      await row(travel).getByText("v1 · No benchmark").waitFor();
      await row(research).getByText("Offline reference · v2 · 100% · Passed").waitFor();
      // A denied or malformed refresh must discard the old badge, but keep draft pins.
      state.denied = true;
      await picker.getByRole("button", { name: "Refresh" }).click();
      await picker.getByRole("alert").waitFor();
      assert.equal(await picker.getByRole("switch").count(), 0);
      state.denied = false; state.malformed = true;
      await picker.getByRole("button", { name: "Retry" }).click();
      await picker.getByRole("alert").waitFor();
      assert.equal(await picker.getByRole("switch").count(), 0);
      state.malformed = false;
      await picker.getByRole("button", { name: "Retry" }).click();
      assert.equal(await channel(travel).inputValue(), "v1");
      await page.getByText("Skills and execution settings", { exact: true }).click();
      const handoffs = page.locator("input[name=handoffs]");
      state.revision = 3;
      await picker.getByRole("button", { name: "Refresh" }).click();
      await row(research).getByText("Offline reference · v3 · 100% · Passed").waitFor();
      const unknown = "sys.unknown", v1 = research + "@v1", v2 = research + "@v2", v3 = research + "@v3";
      const remove = ref => picker.getByRole("button", { name: "Remove " + ref, exact: true });
      await row(research).getByRole("button", { name: "Add pin v3", exact: true }).click();
      assert.equal(await channel(v3).locator("option[value=stable]").isDisabled(), true);
      assert.equal(await channel(research).locator("option[value=v3]").isDisabled(), true);
      await remove(v3).click();
      assert.equal(await toggle(research).getAttribute("aria-checked"), "true");
      assert.equal(await channel(travel).inputValue(), "v1");
      await handoffs.fill([...initial, research + "@stable", v1, v2, "museum-editor", unknown + "@v1", unknown + "@v2"].join(", "));
      assert.equal(await row(research).getByRole("switch").count(), 0);
      assert.equal(await channel(research).inputValue(), "stable");
      assert.equal(await channel(v1).inputValue(), "v1");
      assert.equal(await channel(v2).inputValue(), "v2");
      await remove(unknown + "@v2").click();
      assert.deepEqual((await save(false)).toSorted(), [...initial, v1, v2, "museum-editor", unknown + "@v1"].toSorted());
      await btn("Edit blueprint").click();
      assert.equal(await channel(v1).inputValue(), "v1");
      await channel(v2).selectOption("v3");
      assert.equal(await channel(research).inputValue(), "stable");
      assert.equal(await channel(v1).inputValue(), "v1");
      assert.equal(await channel(v3).inputValue(), "v3");
      await remove(v1).click();
      assert.equal(await channel(v3).inputValue(), "v3");
      assert.equal(await channel(research).inputValue(), "stable");
      await remove(v3).click();
      assert.equal(await toggle(research).getAttribute("aria-checked"), "true");
      await remove(unknown + "@v1").click();
    }
    await channel(travel).selectOption("stable");
    await toggle(research).click();
    await page.setViewportSize({ width: 360, height: 800 });
    await page.emulateMedia({ colorScheme: "dark" });
    assert(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth), "Mobile picker overflow");
    if (process.argv.includes("--screenshots")) {
      await row(travel).scrollIntoViewIfNeeded();
      await page.screenshot({ path: "output/playwright/specialist-picker-mobile.png" });
      await page.setViewportSize({ width: 1360, height: 900 });
      await page.emulateMedia({ colorScheme: "light" });
      await picker.scrollIntoViewIfNeeded();
      await page.screenshot({ path: "output/playwright/specialist-picker-desktop.png" });
    }
    // The registry canonicalizes order when it returns a published blueprint.
    const saved = await save(false);
    assert.deepEqual(saved.toSorted(), [travel + "@stable", verifier, ...(live ? [] : ["museum-editor"])].toSorted());
    await btn("Edit blueprint").click();
    assert.equal(await channel(travel).inputValue(), "stable");
    assert.equal(await toggle(research).getAttribute("aria-checked"), "false");
    assert.deepEqual(errors, []);
    console.log("Specialist creation, publication and mounting verified in Chrome (" + (live ? "local BFF" : "BFF fixture") + ").");
  } finally { await browser.close(); }
}
main().catch(e => { console.error(e); process.exitCode = 1; });
