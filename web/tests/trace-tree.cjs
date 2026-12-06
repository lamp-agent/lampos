const assert = require("node:assert/strict");

// Called after entering Mission Control in the timeline browser suite.
module.exports = async function traceTree(page) {
  const origin = page.viewportSize();
  const dialog = page.getByRole("dialog", { name: "多智能体执行树" });
  const refresh = dialog.getByRole("button", { name: "刷新" });
  const routePath = "**/bff/v1/runs/ask/trace-tree";
  const usage = (cost_micros, child_runs = 0, unpriced_calls = 0) => ({
    cost_micros, child_runs, unpriced_calls, input_tokens: 100 * (1 + child_runs),
    cached_tokens: 40 * (1 + child_runs), output_tokens: 20 * (1 + child_runs),
    tool_calls: 2 * (1 + child_runs), verifier_calls: 1 + child_runs,
  });
  const node = (run_id, agent_id, parent_run_id, self_usage, subtree_usage = self_usage) => ({
    run_id, agent_id, parent_run_id, session_id: run_id === "ask" ? "source" : run_id,
    agent_version: 4, status: "COMPLETED", delegation_kind: parent_run_id ? "spawn_swarm" : "",
    allocated_token_budget: 32000, offloaded_artifact_bytes: 4567, returned_summary_chars: 320,
    bot_hop_count: 0, self_usage, subtree_usage,
  });
  let mode = "live", reads = 0;
  await page.route(routePath, async route => {
    const req = route.request();
    assert.equal(req.method(), "GET");
    assert.equal(req.headers().authorization, "Bearer timeline-test");
    reads++;
    if (mode === "revoked") return route.fulfill({ status: 403, json: { error: "PRIVATE" } });
    const root = node("ask", "dot-default", "outer", usage(25000), usage(100000, 3, 1));
    if (mode === "limit" || mode === "oversize") {
      const children = Array.from({ length: mode === "limit" ? 1023 : 1024 }, (_, i) =>
        node("child-" + i, "specialist-" + i, "ask", usage(0)));
      root.self_usage = usage(0);
      root.subtree_usage = usage(0, children.length);
      return route.fulfill({ json: { root_run_id: "ask", nodes: [root, ...children] } });
    }
    if (reads === 1) root.status = "WAITING_SUBAGENTS";
    if (mode === "mismatch") root.session_id = "foreign";
    const research = node("research", "researcher", "ask", usage(25000), usage(50000, 1));
    Object.assign(research, { barrier_wait_ms: 2300, fastest_member_ms: 420,
      slowest_straggler_ms: 1720, straggler_agent_id: "reviewer" });
    const review = node("review", "reviewer", "research", usage(25000));
    const writer = node("write", "writer", "ask", usage(25000, 0, 1));
    if (mode === "cycle") research.parent_run_id = "review";
    return route.fulfill({ json: { root_run_id: "ask", nodes: [review, research, root, writer] } });
  });
  try {
    await page.getByRole("button", { name: "执行树与成本" }).click();
    await dialog.getByText("每 4 秒自动刷新").waitFor();
    assert.deepEqual(await dialog.locator("bdi").allTextContents(), ["dot-default", "researcher", "reviewer", "writer"]);
    assert.deepEqual(await dialog.locator(".trace-totals dd").allTextContents(), ["$0.10", "480", "8", "4"]);
    assert.deepEqual(await dialog.locator(".trace-own").evaluateAll(bars => bars.map(b => b.style.left)), ["0%", "25%", "50%", "75%"]);
    assert.equal(await dialog.locator(".trace-bar").nth(1).locator("span").first().evaluate(b => b.style.width), "50%");
    await dialog.getByText(/还有 1 次调用未定价/).waitFor();
    await dialog.locator("summary").nth(1).click();
    await dialog.getByText("reviewer · 1,720 毫秒").waitFor();
    await dialog.getByText("全部运行已结束").waitFor();
    assert.equal(reads, 2);
    assert.equal(await dialog.locator("details[open]").count(), 1);
    assert(await dialog.evaluate(el => el.scrollWidth <= el.clientWidth));
    if (process.env.LAMP_TRACE_SCREENSHOTS) await dialog.screenshot({ path: "output/playwright/trace-desktop.png" });
    await page.setViewportSize({ width: 360, height: 800 });
    await page.emulateMedia({ colorScheme: "dark" });
    assert(await dialog.evaluate(el => el.scrollWidth <= el.clientWidth && el.offsetWidth <= window.innerWidth));
    if (process.env.LAMP_TRACE_SCREENSHOTS) await dialog.screenshot({ path: "output/playwright/trace-mobile.png" });
    for (mode of ["mismatch", "cycle", "limit", "oversize", "live", "revoked"]) {
      const response = page.waitForResponse(r => r.url().endsWith("/runs/ask/trace-tree"));
      await refresh.click();
      await response;
      if (mode === "limit") {
        await dialog.getByText("specialist-1022", { exact: true }).waitFor({ state: "attached" });
        assert.equal(await dialog.locator("details").count(), 1024);
        assert.equal(await dialog.locator("table").count(), 0, "collapsed details should be lazy");
        assert.equal(await dialog.locator(".trace-bar span").count(), 0, "zero cost must not draw a bar");
      } else if (mode === "live") {
        await dialog.getByText("全部运行已结束").waitFor();
      } else {
        await dialog.getByRole("alert").waitFor();
        assert.equal(await dialog.locator("details").count(), 0);
        assert(!(await dialog.innerText()).includes("PRIVATE"));
      }
    }
    await dialog.getByText("此任务不存在或你已无权查看。").waitFor();
    await page.keyboard.press("Escape");
    await dialog.waitFor({ state: "detached" });
  } finally {
    await page.unroute(routePath);
    await page.emulateMedia({ colorScheme: null });
    await page.setViewportSize(origin);
  }
};
