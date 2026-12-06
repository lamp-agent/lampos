// Exercise production React and browser isolation against the existing deterministic BFF fixture.
const assert = require("node:assert/strict");
const { chromium } = require(process.env.LAMP_UI_PLAYWRIGHT || "playwright");
const { installFixture, sid } = require("./interactive-browser.cjs");
const { randomUUID } = require("node:crypto");

function tone() {
  const bytes = Buffer.alloc(44 + 16000);
  bytes.write("RIFF");
  bytes.writeUInt32LE(bytes.length - 8, 4);
  bytes.write("WAVEfmt ", 8);
  bytes.writeUInt32LE(16, 16);
  bytes.writeUInt16LE(1, 20);
  bytes.writeUInt16LE(1, 22);
  bytes.writeUInt32LE(8000, 24);
  bytes.writeUInt32LE(16000, 28);
  bytes.writeUInt16LE(2, 32);
  bytes.writeUInt16LE(16, 34);
  bytes.write("data", 36);
  bytes.writeUInt32LE(16000, 40);
  for (let i = 0; i < 8000; i++) bytes.writeInt16LE(Math.sin(i * 0.3) * 10000, 44 + 2 * i);
  return bytes;
}
async function main() {
  const origin = new URL(process.env.LAMP_WORKBENCH_TEST_URL || "http://127.0.0.1:3000");
  assert(["localhost", "127.0.0.1", "[::1]"].includes(origin.hostname));
  const browser = await chromium.launch(
    process.env.LAMP_UI_BROWSER_EXECUTABLE
      ? { executablePath: process.env.LAMP_UI_BROWSER_EXECUTABLE }
      : { channel: process.env.LAMP_UI_BROWSER_CHANNEL || "chrome" },
  );
  const page = await browser.newPage();
  page.setDefaultTimeout(12000);
  const ui = await installFixture(page),
    docs = new Map(),
    errors = [],
    writes = [];
  page.on("pageerror", (e) => errors.push(e.message));
  page.on("request", (r) => {
    if (r.url().includes("blocked.invalid")) errors.push("Unexpected external fetch");
  });
  function create(kind, title, content) {
    const id = randomUUID(),
      doc = {
        canvas_id: id,
        session_id: sid,
        current_revision: 1,
        kind,
        title,
        content,
        updated_by: "AGENT",
      };
    docs.set(id, [doc]);
    ui.emit("canvas.created", doc);
    ui.emit("slot.skeleton", { slot_id: id, kind: "canvas" });
    ui.emit("slot.ready", { slot_id: id, component_type: "canvas", props: { ...doc, revision: 1 } });
    return id;
  }
  const initial = "# Plan\nFirst task\nSecond task";
  const md = create("markdown", "Draft plan", initial);
  create(
    "html",
    "Web fragment",
    '<style>h2{color:rgb(100, 0, 0)}</style><h2>Sandboxed</h2><img src="https://blocked.invalid/image">',
  );
  create("mermaid", "Flow diagram", "graph TD\n A[Start] --> B[Done]");
  create(
    "svg",
    "Vector illustration",
    '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 10 10"><circle cx="5" cy="5" r="4"/><image href="https://blocked.invalid/image"/></svg>',
  );
  function artifact(id, kind, mime, title, size) {
    ui.emit("slot.skeleton", { slot_id: id, kind });
    ui.emit("slot.ready", {
      slot_id: id,
      component_type: kind,
      props: {
        artifact_id: id,
        title,
        mime_type: mime,
        size_bytes: size,
        access_path: "/bff/v1/sessions/" + sid + "/artifacts/" + id + "/access",
      },
    });
  }
  artifact("cover", "image", "image/png", "Cover art", 300);
  artifact("sound", "audio", "audio/wav", "Recorded tone", 16044);
  await page.route("**/artifacts/sound/access", (r) =>
    r.fulfill({
      json: { url: "/bff/v1/media/tone.wav", expires_at: new Date(Date.now() + 60000).toISOString() },
    }),
  );
  await page.route("**/media/tone.wav", (r) => r.fulfill({ contentType: "audio/wav", body: tone() }));
  await page.route("**/bff/v1/canvases/**", async (r) => {
    try {
      const u = new URL(r.request().url());
      assert.equal(u.searchParams.get("session_id"), sid);
      assert.equal(r.request().headers().authorization, "Bearer fixture");
      const [id, sub] = u.pathname.split("/").slice(4),
        hist = docs.get(id);
      assert(hist);
      if (sub === "revisions") {
        const before = Number(u.searchParams.get("before") || Infinity),
          limit = Number(u.searchParams.get("limit"));
        return r.fulfill({
          json: {
            revisions: hist
              .filter((d) => d.current_revision < before)
              .reverse()
              .slice(0, limit)
              .map((d) => ({ revision: d.current_revision, author_type: d.updated_by })),
          },
        });
      }
      if (r.request().method() === "PUT") {
        const q = r.request().postDataJSON(),
          prior = hist.at(-1);
        writes.push(q);
        if (q.expected_revision !== prior.current_revision)
          return r.fulfill({
            status: 409,
            json: { code: "CONFLICT", current_revision: prior.current_revision },
          });
        const next = {
          ...prior,
          content: q.content,
          updated_by: "USER",
          current_revision: prior.current_revision + 1,
        };
        hist.push(next);
        ui.emit("canvas.user_updated", next, "");
        return r.fulfill({ json: next });
      }
      return r.fulfill({
        json: u.searchParams.has("revision")
          ? hist.find((d) => d.current_revision === Number(u.searchParams.get("revision")))
          : hist.at(-1),
      });
    } catch (e) {
      errors.push(e.message);
      await r.abort().catch(() => {});
    }
  });
  const drawer = page.getByRole("complementary", { name: "Co-editing canvas" });
  const btn = (scope, name) => scope.getByRole("button", { name, exact: true });
  const open = (title) => btn(page.locator(".canvas-card").filter({ hasText: title }), "Open canvas").click();
  const source = drawer.getByLabel("Canvas source");
  try {
    await page.goto(origin.href);
    await page.getByLabel("Workspace handle").fill("canvas");
    await btn(page, "Enter workspace").click();
    await open("Draft plan");
    await source.waitFor();
    await btn(drawer, "Preview").click();
    await drawer.getByRole("heading", { name: "Plan", exact: true }).waitFor();
    await btn(drawer, "Edit").click();
    await source.fill(initial + "\nMy changes");
    await btn(drawer, "Save canvas").click();
    await drawer.getByText("Saved v2.").waitFor();
    await source.focus();
    await source.press("Control+Home");
    await source.press("ArrowDown");
    await source.press("Home");
    await source.press("Shift+End");
    await drawer.getByLabel("Selection instruction").fill("Refine this task");
    await btn(drawer, "Queue selection question").click();
    const posted = ui.log.find((e) => e.body?.canvas_selection);
    assert.deepEqual(posted.body.canvas_selection, {
      canvas_id: md,
      base_revision: 2,
      start_line: 2,
      end_line: 2,
      selected_text: "First task",
    });
    await source.fill("Pending human edit");
    const history = docs.get(md),
      remote = {
        ...history.at(-1),
        current_revision: 4,
        updated_by: "AGENT",
        content: initial + "\nRemote change",
      };
    history.push(remote);
    ui.emit("canvas.patched", remote, "");
    await drawer.getByText("Revision v4 arrived while you edited v2.").waitFor();
    assert.equal(await source.inputValue(), "Pending human edit");
    assert.equal(await btn(drawer, "Save canvas").isEnabled(), false);
    await btn(drawer, "Compare latest with draft").click();
    await btn(drawer, "Keep my draft and edit against v4").click();
    await source.fill(remote.content + "\nHuman merge");
    await btn(drawer, "Save canvas").click();
    await drawer.getByText("Saved v5.").waitFor();
    await btn(drawer, "History").click();
    await drawer.getByLabel("Canvas revision").selectOption("4");
    await drawer.getByRole("heading", { name: "v2 → v4" }).waitFor();
    await drawer.getByLabel("Line differences").getByText("+ Remote change", { exact: true }).waitFor();
    await drawer.getByLabel("Canvas revision").selectOption("1");
    await btn(drawer, "Restore v1 as a new revision").click();
    await drawer.getByText("Saved v6.").waitFor();
    assert.equal(await source.inputValue(), initial);
    assert.deepEqual(
      writes.map((w) => w.expected_revision),
      [1, 4, 5],
    );
    await open("Web fragment");
    await btn(drawer, "Preview").click();
    const iframe = drawer.locator("iframe");
    assert.equal(await iframe.getAttribute("sandbox"), "");
    const frame = page.frameLocator('iframe[title="Canvas HTML preview"]');
    await frame.getByText("Sandboxed").waitFor();
    assert.equal(await frame.locator("img,script").count(), 0);
    for (const title of ["Flow diagram", "Vector illustration"]) {
      await open(title);
      await btn(drawer, "Preview").click();
      await drawer.getByRole("img", { name: "Canvas diagram" }).waitFor();
      await page.waitForFunction(() => document.querySelector(".canvas-diagram")?.naturalWidth > 0);
    }
    await btn(drawer, "Close canvas").click();
    await btn(page, "Enlarge Cover art").click();
    await page.getByRole("dialog", { name: "Image viewer · Cover art" }).waitFor();
    await btn(page, "Actual size").click();
    await page.keyboard.press("Escape");
    await page.getByRole("img", { name: "Audio waveform" }).waitFor();
    await page.getByLabel("Seek audio waveform").fill("0.4");
    assert.deepEqual(errors, []);
    assert.deepEqual(ui.errors, []);
    console.log(
      "Canvas editing, selection, revision conflict, isolated previews and media browser checks passed",
    );
  } catch (e) {
    console.error({
      errors,
      transport: ui.errors,
      alerts: await page.getByRole("alert").allTextContents(),
      drawer: await drawer.allTextContents(),
    });
    throw e;
  } finally {
    await browser.close();
  }
}
main().catch((e) => {
  console.error(e);
  process.exitCode = 1;
});
