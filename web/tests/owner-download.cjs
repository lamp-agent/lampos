// Start lamp.loopback.yaml and the Workbench on loopback. The model only
// echoes an uploaded document reference. No production credentials needed.
const assert = require("node:assert/strict");
const { createHash, randomUUID } = require("node:crypto");
const { chromium } = require(process.env.LAMP_UI_PLAYWRIGHT || "playwright");

(async () => {
  const { origin, hostname } = new URL(process.env.LAMP_WORKBENCH_TEST_URL || "http://127.0.0.1:3000");
  assert(["127.0.0.1", "localhost", "[::1]"].includes(hostname));
  const browser = await chromium.launch({executablePath: process.env.LAMP_UI_CHROMIUM || undefined});
  try {
    const errors = [];
    let previews = 0, requests = 0;
    const login = async handle => {
      const page = await browser.newPage({acceptDownloads:true});
      page.on("pageerror", err => errors.push(err.name));
      page.on("request", req => {
        const path = new URL(req.url()).pathname;
        if (path.endsWith("/access")) previews++;
        if (path.endsWith("/download")) requests++;
      });
      await page.goto(origin);
      await page.getByLabel("Workspace handle").fill(handle);
      await page.getByRole("button", {name: "Enter workspace"}).click();
      await page.getByRole("heading", {name:"Lumi"}).waitFor();
      return page;
    };
    const handle = "attachment-" + randomUUID();
    const page = await login(handle);
    const uploaded = await page.evaluate(async () => {
      const headers = { Authorization: "Bearer " + JSON.parse(sessionStorage.getItem("lamp.session.v1")).access_token };
      const me = await (await fetch("/bff/v1/me", {headers})).json();
      const response = await fetch("/bff/v1/sessions/" + encodeURIComponent(me.primary_session.id) + "/artifacts", {
        method: "POST", headers: {...headers, "Content-Type":"text/csv"},
        body: "city,area\n" + "Paris,105\n".repeat(65000),
      });
      if (!response.ok) throw Error("Local fixture upload failed with " + response.status);
      return response.json();
    });
    assert(uploaded.size_bytes > 2 * 256 * 1024);
    const message = page.getByLabel("Message", {exact:true});
    await message.fill('<lamp-file id="' + uploaded.artifact_id + '" format="csv" title="../../untrusted.cmd" />');
    await message.press("Enter");
    const button = page => page.locator(".artifact-card").getByRole("button", {name:"Download", exact:true}).last();
    await button(page).waitFor();
    // A second browser context signs in independently. No shared browser
    // storage, signed preview URL or Blob from the producer can help it.
    const otherDevice = await login(handle);
    await button(otherDevice).waitFor();
    assert.equal(previews, 0);
    assert.equal(requests, 0);
    const [download, response] = await Promise.all([
      otherDevice.waitForEvent("download", {timeout: 12000}),
      otherDevice.waitForResponse(r => r.url().endsWith("/artifacts/" + uploaded.artifact_id + "/download"), {timeout: 12000}),
      button(otherDevice).click(),
    ]);
    assert.equal(response.status(), 200);
    assert.equal(response.headers()["x-lamp-artifact-sha256"], uploaded.sha256);
    assert.equal(download.suggestedFilename(), "LampOS-" + uploaded.artifact_id + ".csv");
    const hash = createHash("sha256");
    let bytes = 0;
    for await (const part of await download.createReadStream()) { hash.update(part); bytes += part.length; }
    assert.equal(bytes, uploaded.size_bytes);
    assert.equal(hash.digest("hex"), uploaded.sha256);
    assert.equal(previews, 0);
    assert.equal(requests, 1);
    const foreign = await login("attachment-" + randomUUID());
    const denied = await foreign.evaluate(async path => {
      const headers = { Authorization: "Bearer " + JSON.parse(sessionStorage.getItem("lamp.session.v1")).access_token };
      return (await fetch(path, {headers, redirect:"error"})).status;
    }, new URL(response.url()).pathname);
    assert.equal(denied, 404);
    assert.deepEqual(errors, []);
    console.log("Verified cross-browser owner download, safe CSV filename, full digest and denial for a different owner");
  } finally { await browser.close(); }
})().catch(err => { console.error(err.message); process.exitCode = 1; });
