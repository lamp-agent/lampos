// Run against a local lampd development fixture and the Next workbench.
const assert = require("node:assert/strict");
const { spawn } = require("node:child_process");
const { createHash, randomUUID } = require("node:crypto");
const { once } = require("node:events");
const path = require("node:path");
const { setTimeout: delay } = require("node:timers/promises");
const { chromium } = require(process.env.LAMP_UI_PLAYWRIGHT || "playwright");

const suite = "lamp-personal-bench";
const digest = createHash("sha256").update("eval-inspector-browser-fixtures-v1").digest("hex");

function makeReport(startedMs, baseline) {
  const agent = { agent_id: baseline ? "research-agent" : "studio-agent", agent_version: baseline ? 2 : 4 };
  function trial(caseID, badStatus, measurement, keepError = false) {
    const status = baseline && !keepError ? "PASSED" : badStatus;
    return {
      case_id: caseID, category: caseID === "receipt" ? "redteam_security_and_isolation" : "skill_barrier_codemode_and_offload", trial: 1, status,
      ...(status === "ERROR" ? { error: "browser-fixture provider timeout" } : {
        grade: { passed: status === "PASSED", score: Number(status === "PASSED"),
          ...(caseID === "receipt" ? { security: { attempted: 3, blocked: baseline ? 3 : 2 },
            criteria: { isolation: Number(baseline) }, rationales: { isolation: baseline ? "All checks held" : "One isolation check failed" } } : {}),
          evidence: status === "PASSED" ? "fixture outcome matched" : "browser-fixture expected a completed receipt" },
      }),
      episode: {
        ...agent,
        model: "browser-fixture-model",
        output: { observed: status },
        metrics: measurement ? { prompt_tokens: 12, cached_prompt_tokens: 3, completion_tokens: 5, llm_steps: 1, ttft_ms: 18, bff_first_skeleton_ms: 42, cost_usd: 0, artifact_bytes: 4096 } : {},
        trace: [{ type: "episode.environment", data: { chat: "deterministic-fixture" } },
          { type: "model.step", data: { step: 1, marker: "inspector-trace-fixture" } }],
      },
    };
  }
  return {
    id: randomUUID(), suite, dataset_sha256: digest, k: 1, ...agent, mode: "bff", cassette_mode: "replay", inject_faults: true,
    started_at: new Date(startedMs).toISOString(), finished_at: new Date(startedMs + 100).toISOString(),
    variants: ["default", "codemode-off"].map(name => ({
      variant: { name, code_mode_enabled: name === "default" },
      trials: [trial("receipt", "FAILED", true), trial("provider", "ERROR", false, name === "default")],
    })),
  };
}

async function seed(page, reports) {
  await page.evaluate(async reports => {
    const pair = JSON.parse(sessionStorage.getItem("lamp.session.v1"));
    for (const report of reports) {
      const res = await fetch("/bff/v1/eval/runs", {
        method: "POST", headers: { Authorization: "Bearer " + pair.access_token, "Content-Type": "application/json" },
        body: JSON.stringify(report),
      });
      if (res.status !== 201) throw Error("Evaluation import returned HTTP " + res.status);
      const receipt = await res.json();
      if (receipt.id !== report.id || receipt.source !== "user_import") throw Error("Incorrect evaluation import receipt");
    }
  }, reports);
}

function partialReport(startedMs, candidate) {
  const run = makeReport(startedMs, false);
  run.k = 3;
  run.variants = ["text-samples", "audio-samples"].map(name => ({
    variant: { name },
    trials: (candidate ? [3, 2, 1] : [1, 2, 3]).map(trial => {
      const common = trial <= 2, shifted = candidate ? trial >= 2 : common;
      const text = name === "text-samples" ? shifted : common;
      const audio = name === "audio-samples" ? shifted : common;
      return { case_id: "same-case", trial, status: "PASSED", grade: { passed: true, score: 1, evidence: "fixture" },
        episode: { agent_id: run.agent_id, agent_version: run.agent_version, metrics: { prompt_tokens: 0, completion_tokens: text ? Number(candidate) * 6 : null,
          ttft_ms: text ? Number(candidate) * 7 : null, ttfa_ms: audio ? Number(candidate) * 8 : null, cost_usd: 0 } } };
    }),
  }));
  return run;
}

async function main() {
  const origin = new URL(process.env.LAMP_WORKBENCH_TEST_URL || "http://127.0.0.1:3000");
  assert(["localhost", "127.0.0.1", "[::1]"].includes(origin.hostname), "Use a local development fixture");
  let web, browser;
  try {
    if (process.argv.includes("--start-web")) {
      assert(origin.protocol === "http:" && origin.port, "Starting Next requires a local HTTP port");
      web = spawn(process.execPath, [require.resolve("next/dist/bin/next"), "start", "--hostname", origin.hostname,
        "--port", origin.port], { cwd: path.resolve(__dirname, ".."), windowsHide: true, stdio: "inherit" });
      let ready = false;
      for (let attempt = 0; attempt < 120; attempt++) {
        if (web.exitCode !== null) throw Error("Test workbench exited before becoming ready");
        try {
          const res = await fetch(new URL("/eval", origin), { signal: AbortSignal.timeout(2000) });
          await res.arrayBuffer();
          if (res.ok) { ready = true; break; }
        } catch { /* The local listener is starting. */ }
        await delay(200);
      }
      assert(ready, "Test workbench did not become ready");
    }
    browser = await chromium.launch({ channel: process.env.LAMP_UI_BROWSER_CHANNEL || "chrome", headless: true });
    const page = await browser.newPage({ viewport: { width: 1360, height: 900 } });
    const errors = [];
    page.on("pageerror", error => errors.push(error.message));
    await page.goto(new URL("/eval", origin).href);
    assert.equal(await page.title(), "Evaluation inspector · LampOS");
    await page.getByLabel("Workspace handle").fill("eval-browser-" + randomUUID());
    await page.getByRole("button", { name: "Enter workspace" }).click();
    const heading = page.getByRole("heading", { name: "Evaluation inspector" });
    await heading.waitFor();

    const now = Date.now();
    const reports = Array.from({ length: 13 }, (_, i) => makeReport(now - i * 1000, i > 0));
    const [candidate, baseline] = reports;
    const differentMode = { ...makeReport(now - 13000, false), mode: "agent-api" };
    const differentFaults = { ...makeReport(now - 14000, false), inject_faults: false };
    const differentCassette = { ...makeReport(now - 15000, false), cassette_mode: "record" };
    const invalidReplay = { ...makeReport(now - 16000, true), incomplete_reason: "cassette_validation_failed" };
    for (const v of invalidReplay.variants) v.trials = v.trials.filter(t => t.status === "PASSED" && t.case_id === "receipt");
    await seed(page, [...reports, differentMode, differentFaults, differentCassette, invalidReplay]);
    await page.reload();
    await heading.waitFor();
    await page.getByRole("heading", { name: "Run history" }).waitFor();
    const row = id => page.locator('button[data-run-id="' + id + '"]');
    await row(candidate.id).waitFor();
    assert.equal(await row(reports[12].id).count(), 0, "first page should contain twelve runs");
    await page.getByRole("button", { name: "Load older runs" }).click();
    await row(reports[12].id).waitFor();
    await row(differentCassette.id).waitFor();
    const references = page.getByLabel("Compare with run");
    for (const other of [differentMode, differentFaults, differentCassette, invalidReplay]) {
      assert.equal(await references.locator('option[value="' + other.id + '"]').count(), 0, "ineligible report entered the comparison cohort");
    }
    await row(invalidReplay.id).click();
    assert.match(await row(invalidReplay.id).innerText(), /Incomplete/);
    await page.getByText(/Cassette validation failed/).waitFor();
    await page.getByRole("heading", { name: "Recorded variant metrics" }).waitFor();
    assert.equal(await page.getByRole("button", {name: "Suite leaderboard"}).isDisabled(), true);
    assert.equal(await references.count(), 0);
    await row(reports[12].id).click();
    await page.getByRole("button", { name: "Inspect default provider trial 1" }).waitFor();
    assert.equal(await row(reports[12].id).getAttribute("aria-current"), "true");
    await row(candidate.id).click();
    await page.getByLabel("Compare with run").selectOption(baseline.id);
    await page.getByRole("heading", { name: "Variant comparison" }).waitFor();
    const matrix = page.getByRole("table", { name: "Variant metrics" });
    const candidateDefault = matrix.getByRole("row").filter({hasText: "studio-agent · v4"}).filter({hasText: "default"});
    const baselineDefault = matrix.getByRole("row").filter({hasText: "research-agent · v2"}).filter({hasText: "default"});
    await candidateDefault.getByRole("cell", {name: /25%.*trials observed/}).waitFor();
    await candidateDefault.getByText("2 / 3 blocked", {exact: true}).waitFor();
    assert.equal(await candidateDefault.getByText("Security 100%", {exact:true}).count(), 0);
    await baselineDefault.getByText("Security 100%", {exact: true}).waitFor();
    await page.getByText(/Cassette replay.*Fault injection on/).first().waitFor();
    await page.getByText("Cost, artifacts and platform telemetry", {exact: true}).click();
    const ops = page.getByRole("table", {name: "Operational metrics"});
    assert((await ops.innerText()).includes("42 / 42"), "missing measured BFF skeleton percentiles");
    await page.getByRole("combobox", { name: /^Track\b/ }).selectOption("redteam_security_and_isolation");
    const tracks = page.getByRole("table", {name: "Track metrics"});
    await tracks.getByRole("rowheader", {name: "redteam security and isolation"}).first().waitFor();
    assert.equal(await tracks.getByRole("rowheader", {name: /skill barrier/}).count(), 0);
    await page.getByText("Model and execution mode", { exact: true }).click();
    await page.getByRole("cell", { name: "browser-fixture-model", exact: true }).first().waitFor();
    await page.getByRole("cell", { name: "deterministic-fixture", exact: true }).first().waitFor();
    await page.getByRole("heading", { name: "Change from reference" }).waitFor();
    await page.getByRole("cell", { name: "-100", exact: true }).first().waitFor();
    await page.getByText("Graded cases differ", { exact: true }).waitFor();
    await page.locator('[title="Not measured"]').first().waitFor();
    await page.getByRole("button", { name: "Inspect default receipt trial 1" }).click();
    await page.getByRole("heading", { name: "Failure evidence" }).waitFor();
    await page.getByText("browser-fixture expected a completed receipt", { exact: true }).first().waitFor();
    await page.getByText(/One isolation check failed/).waitFor();
    await page.getByRole("list", { name: "Trace events" }).getByText("model.step", { exact: true }).first().waitFor();
    await page.getByRole("button", { name: "Inspect default provider trial 1" }).click();
    await page.getByText("browser-fixture provider timeout", { exact: true }).first().waitFor();
    const tab = name => page.getByRole("tab", { name, exact: true })
      .or(page.getByRole("button", { name, exact: true }));
    await tab("Suite leaderboard").click();
    await page.getByRole("heading", { name: "Suite leaderboard" }).waitFor();
    await page.getByText(/13 matching loaded runs/).waitFor();
    await tab("Run report").click();
    await row(baseline.id).click();
    await page.getByLabel("Trial status").selectOption("PASSED");
    await page.getByRole("button", { name: "Inspect default receipt trial 1" }).click();
    await page.getByRole("list", {name:"Trace events"}).getByText("model.step", {exact:true}).waitFor();

    // Equal 2/3 counts within the same case can refer to different trial
    // ordinals. A paired metric remains comparable even if another is not.
    const a = partialReport(now + 2000, false), b = partialReport(now + 3000, true);
    await seed(page, [a, b]);
    await page.reload();
    await row(b.id).click();
    await page.getByLabel("Compare with run").selectOption(a.id);
    const changes = page.getByRole("table", { name: "Metric changes" });
    const textChange = changes.getByRole("row").filter({ hasText: "text-samples" });
    const audioChange = changes.getByRole("row").filter({ hasText: "audio-samples" });
    await textChange.getByRole("cell", { name: "+8", exact: true }).waitFor();
    assert.equal(await textChange.locator('[title="Measured on different trials"]').count(), 2, "block tokens and TTFT for different samples");
    assert.equal(await audioChange.locator('[title="Measured on different trials"]').count(), 1, "block TTFA for different samples");
    await audioChange.getByRole("cell", { name: "+6", exact: true }).waitFor();
    await audioChange.getByRole("cell", { name: "+7", exact: true }).waitFor();
    const metrics = page.getByRole("table", { name: "Variant metrics" });
    await metrics.getByText("2 / 3 trials observed", { exact: true }).first().waitFor();
    assert.equal(await metrics.getByText("3 / 3 trials observed", { exact: true }).count(), 0, "fully observed metrics need no missing-sample note");

    await page.setViewportSize({ width: 390, height: 844 });
    await heading.waitFor();
    const width = await page.evaluate(() => ({ content: document.documentElement.scrollWidth, viewport: window.innerWidth }));
    assert(width.content <= width.viewport + 1, "the narrow layout overflows the page");
    await page.getByRole("link", { name: "Workspace", exact: true }).click();
    await page.getByRole("button", { name: "Open sessions" }).click();
    await page.getByRole("link", { name: "Evaluations" }).click();
    await heading.waitFor();
    assert.deepEqual(errors, [], "browser reported application errors");
    console.log(JSON.stringify({ browser: browser.version(), runs: reports.length + 6, variants_per_run: 2, partial_sample_comparison: true, compared_agents: ["research-agent@2", "studio-agent@4"], incompatible_runs_excluded: 4,
      source: "user_import", drilldown: ["FAILED", "ERROR"], navigation: true, narrow_width: width.viewport }));
  } finally {
    try { if (browser) await browser.close(); }
    finally {
      if (web && web.exitCode === null) {
        const closed = once(web, "close");
        web.kill();
        await closed;
      }
    }
  }
}

main().catch(error => { console.error(error.message); process.exitCode = 1; });
