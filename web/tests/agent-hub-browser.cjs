// Run with LAMP_WORKBENCH_TEST_URL pointing at a local workbench and loopback gateway.
const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");
const { chromium } = require(process.env.LAMP_UI_PLAYWRIGHT || "playwright");

async function main() {
  const origin = new URL(process.env.LAMP_WORKBENCH_TEST_URL || "http://127.0.0.1:3000");
  assert(["localhost", "127.0.0.1", "[::1]"].includes(origin.hostname), "Use a local development fixture");
  const browser = await chromium.launch({ channel: process.env.LAMP_UI_BROWSER_CHANNEL || "chrome" });
  const page = await browser.newPage({ viewport: { width: 1360, height: 900 } });
  const crashes = [];
  try {
    page.on("pageerror", e => crashes.push(e.message));
    const button = name => page.getByRole("button", { name, exact: true });
    const hub = () => button("Agent Hub").click();
    const card = name => page.getByRole("region", { name: "Agent catalog" }).getByRole("button", { name: new RegExp(name) });
    await page.goto(origin.href);
    await page.getByLabel("Workspace handle").fill("studio-" + randomUUID());
    await button("Enter workspace").click();
    await page.getByRole("heading", { name: "Personal Dot", exact: true }).waitFor();
    // The loopback model echoes the prompt through the real gateway, lexer and app journal.
    const sample = 'Report\n\n<lamp-file id="missing" format="pdf" title="Unavailable report"/>\n\nNext paragraph\n\n```text\n<lamp-card type="entity-detail" ref="literal"/>\n```';
    await page.getByLabel("Message", { exact: true }).fill(sample);
    await button("Send message").click();
    const rendered = page.getByRole("article", { name: "Agent response", exact: true });
    await rendered.getByText("Unavailable report", { exact: true }).waitFor();
    await rendered.getByText("Next paragraph", { exact: true }).waitFor();
    await rendered.locator("pre code", { hasText: '<lamp-card type="entity-detail" ref="literal"/>' }).waitFor();
    assert.equal(await rendered.locator(".rich-card").count(), 1);
    await page.reload({ waitUntil: "domcontentloaded" });
    await rendered.getByText("Unavailable report", { exact: true }).waitFor();
    assert.equal(await rendered.count(), 1);
    await hub();
    await card("Deep Researcher").click();
    await page.getByText("lamp-research-report", { exact: true }).waitFor();
    await page.getByText("Ephemeral sandbox", { exact: true }).waitFor();
    await card("Computer Operator").click();
    await page.getByText("lamp-workspace-inventory", { exact: true }).waitFor();
    assert.equal(await page.getByText("lamp-research-report", { exact: true }).count(), 0);
    await button("Install agent").click();
    const opened = page.waitForResponse(r => new URL(r.url()).pathname === "/bff/v1/agents/computer-operator/sessions" && r.request().method() === "POST");
    await button("Start session").click();
    const operatorSession = await (await opened).json();
    assert.equal(operatorSession.agent_id, "computer-operator");
    const status = page.waitForResponse(r => new URL(r.url()).pathname === "/bff/v1/computer");
    await button("Computer").click();
    const computer = await status;
    assert.equal(computer.status(), 200);
    assert.equal(new URL(computer.url()).searchParams.get("session_id"), operatorSession.id);
    await button("Close cloud computer").click();
    await hub();
    await card("Deep Researcher").click();
    await button("Install agent").click();
    await button("Start session").click();
    await page.locator(".stage-header .agent-identity", { hasText: "Deep Researcher · v1" }).waitFor();
    assert.equal(await button("Computer").count(), 0);
    const submission = page.waitForResponse(r => /^\/bff\/v1\/sessions\/[^/]+\/messages$/.test(new URL(r.url()).pathname) && r.request().method() === "POST");
    await page.getByLabel("Message", { exact: true }).fill("Summarize the test notebook.");
    await button("Send message").click();
    const reply = await submission;
    assert(reply.ok(), "specialist submission HTTP " + reply.status());
    assert.equal(reply.request().postDataJSON().text, "Summarize the test notebook.");
    const dock = page.getByRole("complementary", { name: "Session dock" });
    await dock.locator(".nav-row .agent-identity", { hasText: "Deep Researcher · v1" }).first().waitFor();
    await button("Personal Dot").click();
    await button("Voice call").waitFor();
    assert.equal(await page.getByText("Summarize the test notebook.", { exact: true }).count(), 0);
    await hub();
    await button("Create an agent").click();
    const id = "studio-" + randomUUID().slice(0, 8);
    await page.getByLabel("Agent ID", { exact: true }).fill(id);
    await page.getByLabel("Visibility", { exact: true }).selectOption("PUBLIC");
    await page.getByLabel("Visibility", { exact: true }).selectOption("PRIVATE");
    await page.getByLabel("System prompt", { exact: true }).fill("Summarize project notebooks.");
    await page.getByText("Skills and execution settings", { exact: true }).click();
    const policy = page.getByLabel("Actions after reading external content");
    assert.equal(await policy.inputValue(), "STRICT_HITL");
    await policy.selectOption("CLEAN_ROOM_VERIFY_THEN_HITL");
    await page.getByLabel("Allowed outbound domains").fill("reports.example.com");
    await page.getByLabel("Block actions the verifier").check();
    await button("Create agent").click();
    await page.getByText("Summarize project notebooks.", { exact: true }).waitFor();
    await button("Edit blueprint").click();
    await page.getByLabel("System prompt", { exact: true }).fill("Summarize project notebooks and their open questions.");
    const saving = page.waitForRequest(r => new URL(r.url()).pathname.endsWith("/" + id + "/versions"));
    await button("Save blueprint").click();
    const publication = await saving;
    assert.equal(publication.headers()["if-match"], '"1"');
    const blueprint = publication.postDataJSON();
    assert.equal(blueprint.ifc_policy, "CLEAN_ROOM_VERIFY_THEN_HITL");
    assert.deepEqual(blueprint.allowed_egress_domains, ["reports.example.com"]);
    assert.equal(blueprint.block_unaligned, true);
    await page.getByText("Summarize project notebooks and their open questions.", { exact: true }).waitFor();
    await button("Edit blueprint").click();
    const firstEditor = await page.evaluate(async id => {
      const path = "/bff/v1/agents/" + encodeURIComponent(id);
      const headers = { Authorization: "Bearer " + JSON.parse(sessionStorage.getItem("lamp.session.v1")).access_token };
      const previous = await fetch(path, { headers });
      const { version } = await previous.json();
      const { agent_id, version: revision, created_at, ...blueprint } = version;
      const updated = await fetch(path + "/versions", {
        method: "POST", headers: { ...headers, "Content-Type": "application/json", "If-Match": previous.headers.get("ETag") },
        body: JSON.stringify({ ...blueprint, system_prompt: "Review current notebooks." }),
      });
      return updated.status;
    }, id);
    assert.equal(firstEditor, 201);
    await page.getByLabel("System prompt", { exact: true }).fill("Draft from a concurrent editor.");
    await button("Save blueprint").click();
    await page.getByText(/Another editor updated this blueprint/).waitFor();
    assert.equal(await page.getByLabel("System prompt", { exact: true }).inputValue(), "Draft from a concurrent editor.");
    await button("Open current blueprint").click();
    await page.getByText("Review current notebooks.", { exact: true }).waitFor();
    await button("Installation settings").click();
    await page.getByLabel("Personal instructions").fill("Keep summaries brief.");
    const installing = page.waitForResponse(r => new URL(r.url()).pathname.endsWith("/" + id + "/install"));
    await button("Save settings").click();
    assert((await installing).ok());
    await button("Start session").click();
    await page.locator(".stage-header .agent-identity", { hasText: /v3/ }).waitFor();
    await page.setViewportSize({ width: 390, height: 844 });
    await button("Open sessions").click();
    await hub();
    await page.getByRole("heading", { name: "Agent Hub" }).waitFor();
    assert(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth), "mobile hub overflows");
    assert.deepEqual(crashes, []);
    console.log("Agent Hub browser checks passed");
  } catch (err) {
    console.error({ crashes, alerts: await page.getByRole("alert").allTextContents(), headings: await page.getByRole("heading").allTextContents() });
    throw err;
  } finally { await browser.close(); }
}

main().catch(e => { console.error(e); process.exitCode = 1; });
