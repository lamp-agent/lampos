// Run a real lampd with a deterministic loopback model and a production Next workbench.
// The browser, authenticated BFF, gateway, runtime, tool dispatcher and canvas store use normal HTTP.
const assert = require("node:assert/strict");
const http = require("node:http"),
  net = require("node:net"),
  os = require("node:os"),
  path = require("node:path");
const { spawn } = require("node:child_process"),
  fs = require("node:fs/promises"),
  { once } = require("node:events"),
  { randomUUID } = require("node:crypto");
const { chromium } = require(process.env.LAMP_UI_PLAYWRIGHT || "playwright");

async function main() {
  const exe = process.env.LAMP_UI_LAMPD;
  assert(exe && path.isAbsolute(exe), "Set LAMP_UI_LAMPD to the absolute path of a built lampd");
  const origin = new URL(process.env.LAMP_WORKBENCH_TEST_URL || "http://127.0.0.1:3000");
  assert(["localhost", "127.0.0.1", "[::1]"].includes(origin.hostname));
  const port = Number(process.env.LAMP_UI_LAMPD_PORT || 8080);
  const check = net.createServer();
  check.listen(port, "127.0.0.1");
  await once(check, "listening");
  await new Promise((r) => check.close(r));
  const work = await fs.mkdtemp(path.join(os.tmpdir(), "lamp-ui-live-canvas-"));
  const original = "First line\nSelected outline\nEnd",
    issues = [];
  let receivedSelection = false,
    canvasID = "";
  const provider = http.createServer(async (req, res) => {
    try {
      assert.equal(req.url, "/v1/chat/completions");
      const parts = [];
      for await (const chunk of req) parts.push(chunk);
      const turn = JSON.parse(Buffer.concat(parts).toString()),
        tail = turn.messages.at(-1);
      let delta,
        stop = "stop";
      if (tail.role === "tool") {
        const receipt = JSON.stringify(tail.content).replaceAll('\\"', '"');
        const hit = receipt.match(/"canvas_id"\s*:\s*"([0-9a-f-]{36})"/i);
        if (!hit) throw new Error("No canvas receipt returned by the runtime");
        canvasID = hit[1];
        delta = { content: '<lamp-canvas id="' + canvasID + '" revision="1" />' };
      } else if (JSON.stringify(turn.messages).includes("Improve this outline")) {
        const context = JSON.stringify(turn.messages);
        receivedSelection = context.includes("Selected outline") && context.includes(canvasID);
        delta = { content: "Selection reviewed." };
      } else {
        stop = "tool_calls";
        delta = {
          tool_calls: [
            {
              index: 0,
              id: "studio-create",
              type: "function",
              function: {
                name: "canvas_create",
                arguments: JSON.stringify({ title: "Release outline", kind: "markdown", content: original }),
              },
            },
          ],
        };
      }
      if (turn.stream) {
        res.writeHead(200, { "Content-Type": "text/event-stream" });
        res.end(
          "data: " +
            JSON.stringify({ choices: [{ index: 0, delta, finish_reason: stop }] }) +
            "\n\ndata: [DONE]\n\n",
        );
      } else {
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(
          JSON.stringify({
            choices: [{ index: 0, message: { role: "assistant", ...delta }, finish_reason: stop }],
          }),
        );
      }
    } catch (e) {
      issues.push(e.message);
      res.writeHead(400);
      res.end();
    }
  });
  let daemon, browser;
  try {
    provider.listen(0, "127.0.0.1");
    await once(provider, "listening");
    const fixture = await fs.readFile(
      path.resolve(__dirname, "../../deploy/configs/lamp.loopback.yaml"),
      "utf8",
    );
    const config = fixture
      .replace('listen: "127.0.0.1:8080"', 'listen: "127.0.0.1:' + port + '"')
      .replace(
        "  endpoints:",
        "  endpoints:\n    studio-chat: {protocol: openai-chat, base_url: http://127.0.0.1:" +
          provider.address().port +
          "/v1, model: fixture, timeout: 15s, max_concurrency: 4}",
      )
      .replace("dot.chat: [fixture]", "dot.chat: [studio-chat]")
      .replace("subagent.worker: [fixture]", "subagent.worker: [studio-chat]");
    assert(config.includes("protocol: openai-chat"));
    await fs.writeFile(path.join(work, "fixture.yaml"), config);
    daemon = spawn(exe, ["-config", "fixture.yaml"], {
      cwd: work,
      windowsHide: true,
      stdio: ["ignore", "ignore", "pipe"],
      env: { ...process.env, LAMP_APP_VIEW_DIR: path.join(work, "views") },
    });
    let startup = "";
    daemon.stderr.on("data", (chunk) => {
      startup = (startup + chunk.toString()).slice(-550);
    });
    for (let i = 0; i < 80; i++) {
      if (daemon.exitCode !== null) throw new Error("Local lampd exited before startup: " + startup);
      if (
        await fetch("http://127.0.0.1:" + port + "/healthz").then(
          (r) => r.ok,
          () => false,
        )
      )
        break;
      await new Promise((r) => setTimeout(r, 125));
    }
    browser = await chromium.launch(
      process.env.LAMP_UI_BROWSER_EXECUTABLE
        ? { executablePath: process.env.LAMP_UI_BROWSER_EXECUTABLE }
        : { channel: process.env.LAMP_UI_BROWSER_CHANNEL || "chrome" },
    );
    const page = await browser.newPage();
    page.setDefaultTimeout(22000);
    page.on("pageerror", (e) => issues.push(e.message));
    const button = (scope, name) => scope.getByRole("button", { name, exact: true });
    await page.goto(origin.href);
    await page.getByLabel("Workspace handle").fill("canvas-" + randomUUID());
    await button(page, "Enter workspace").click();
    await page.getByLabel("Message", { exact: true }).waitFor();
    // Provision a private specialist through the normal owner-facing BFF.
    const taskID = await page.evaluate(async () => {
      const agent = "studio-" + crypto.randomUUID().slice(0, 8),
        token = JSON.parse(sessionStorage.getItem("lamp.session.v1")).access_token;
      async function post(p, body) {
        const res = await fetch("/bff/v1" + p, {
          method: "POST",
          headers: { Authorization: "Bearer " + token, "Content-Type": "application/json" },
          body: JSON.stringify(body),
        });
        if (!res.ok) throw new Error("Fixture provisioning failed (" + res.status + ")");
        return res.json();
      }
      await post("/agents", {
        agent_id: agent,
        archetype: "TASK_SPECIALIST",
        visibility: "PRIVATE",
        version: {
          system_prompt: "Use the requested canvas tools.",
          tool_policy: {
            allowed_tools: ["canvas_create", "canvas_read", "canvas_patch"],
            always_loaded_tools: ["canvas_create", "canvas_read", "canvas_patch"],
          },
          sandbox_policy: "NONE",
        },
      });
      return (await post("/agents/" + agent + "/sessions", { title: "Studio workspace" })).id;
    });
    await page.reload();
    const message = page.getByLabel("Message", { exact: true });
    await page.getByRole("heading", { name: "Personal Dot", exact: true }).waitFor();
    await message.fill("Personal draft");
    // Hold authorization for the selected task. The previous room must not
    // accept input during this interval and must retain its draft on failure.
    let release;
    const hold = new Promise(resolve => { release = resolve; });
    const target = new URL("/bff/v1/sessions/" + taskID, origin).href;
    await page.route(target, async route => {
      await hold;
      await route.fulfill({status: 503, json: {code: "session_lookup_unavailable"}});
    }, {times: 1});
    const task = page.getByRole("button", { name: /Studio workspace/ });
    try {
      await task.click();
      await page.getByRole("status").filter({hasText: "Opening Studio workspace"}).waitFor();
      assert.equal(await message.isVisible(), false, "old session composer remained interactive during navigation");
    } finally { release(); }
    await page.getByRole("heading", {name: "Personal Dot", exact: true}).waitFor();
    assert.equal(await message.inputValue(), "Personal draft");
    await task.click();
    await page.getByRole("heading", {name: "Studio workspace", exact: true}).waitFor();
    assert.equal(await message.inputValue(), "");
    await message.fill("Create the outline.");
    await button(page, "Send message").click();
    await button(page, "Open canvas").first().click();
    const drawer = page.getByRole("complementary", { name: "Co-editing canvas" });
    const source = drawer.getByLabel("Canvas source");
    await source.waitFor();
    assert.equal(await source.inputValue(), original);
    await source.fill(original + "\nOwner addition");
    await button(drawer, "Save canvas").click();
    await drawer.getByText("Saved v2.").waitFor();
    await source.focus();
    await source.press("Control+Home");
    await source.press("ArrowDown");
    await source.press("Home");
    await source.press("Shift+End");
    await drawer.getByLabel("Selection instruction").fill("Improve this outline");
    await drawer.getByRole("button", { name: /Ask about selection|Queue selection question/ }).click();
    await page.getByText("Selection reviewed.", { exact: true }).waitFor();
    assert(receivedSelection);
    await button(drawer, "History").click();
    await drawer.getByLabel("Canvas revision").selectOption("1");
    await button(drawer, "Restore v1 as a new revision").click();
    await drawer.getByText("Saved v3.").waitFor();
    assert.equal(await source.inputValue(), original);
    assert.deepEqual(issues, []);
    console.log("Live lampd Canvas create, human edit, Highlight-to-Ask and historical restore passed");
  } finally {
    if (browser) await browser.close();
    if (daemon && daemon.exitCode === null) {
      const exited = once(daemon, "exit");
      daemon.kill();
      await exited;
    }
    provider.closeAllConnections();
    await new Promise((r) => provider.close(r));
    await fs.rm(work, { recursive: true, force: true });
  }
}
main().catch((e) => {
  console.error(e);
  process.exitCode = 1;
});
