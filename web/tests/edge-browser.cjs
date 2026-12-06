// Run against an edge-enabled local lampd and the production workbench.
const assert = require("node:assert/strict");
const { createHash, generateKeyPairSync, randomUUID, sign } = require("node:crypto");
const { chromium } = require(process.env.LAMP_UI_PLAYWRIGHT || "playwright");

async function main() {
  const app = new URL(process.env.LAMP_WORKBENCH_TEST_URL || "http://127.0.0.1:3000");
  const gateway = new URL(process.env.LAMP_EDGE_TEST_GATEWAY || "http://127.0.0.1:8080");
  for (const url of [app, gateway]) assert(["localhost", "127.0.0.1", "[::1]"].includes(url.hostname));
  const { publicKey, privateKey } = generateKeyPairSync("ed25519");
  const publicBytes = Buffer.from(publicKey.export({ format: "jwk" }).x, "base64url");
  const fingerprint = createHash("sha256").update(publicBytes).digest("hex");
  const name = "Edge UI " + randomUUID();
  async function deviceAPI(path, body) {
    const res = await fetch(new URL("/v1/agent-api/edge/pair/" + path, gateway), {
      method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body), signal: AbortSignal.timeout(8000),
    });
    assert(res.ok, path + " HTTP " + res.status); return res.json();
  }
  const ticket = await deviceAPI("start", { device_name: name, os_arch: "linux/amd64", ed25519_public_key: publicBytes.toString("base64") });
  const browser = await chromium.launch(process.env.LAMP_UI_BROWSER_EXECUTABLE ? { executablePath: process.env.LAMP_UI_BROWSER_EXECUTABLE } : { channel: process.env.LAMP_UI_BROWSER_CHANNEL || "chrome" });
  async function open(handle) {
    const page = await browser.newPage();
    page.setDefaultTimeout(10000);
    await page.goto(app.href); await page.getByLabel("Workspace handle").fill(handle);
    await page.getByRole("button", { name: "Enter workspace" }).click();
    await page.getByRole("button", { name: "Local devices" }).click();
    return page.getByRole("dialog", { name: "Local devices" });
  }
  try {
    const panel = await open("edge-ui-" + randomUUID());
    await panel.getByRole("textbox", { name: /Pairing code/ }).fill(ticket.user_code);
    await panel.getByRole("button", { name: "Look up device" }).click();
    await panel.getByText(name, { exact: true }).waitFor();
    await panel.getByText(fingerprint, { exact: true }).waitFor();
    await panel.getByRole("button", { name: "Approve pairing" }).click();
    await panel.getByText("Device paired.", { exact: true }).waitFor();
    const signature = sign(null, Buffer.from("lamp:edge:pair:v1\n" + ticket.pair_id), privateKey);
    const registered = await deviceAPI("poll", { pair_id: ticket.pair_id, signature: signature.toString("base64") });
    assert.equal(registered.status, "APPROVED"); assert(registered.device_id);
    const row = panel.getByRole("article").filter({ hasText: name });
    await row.getByText("Offline", { exact: true }).waitFor();
    const foreign = await open("edge-ui-" + randomUUID());
    await foreign.getByText("No devices paired yet.").waitFor();
    assert.equal(await foreign.getByText(name, { exact: true }).count(), 0);
    await row.getByRole("button", { name: "Revoke device" }).click();
    await panel.getByRole("button", { name: "Confirm revocation" }).click();
    await row.getByText("Revoked", { exact: true }).waitFor();
    console.log("Edge workbench gateway pairing, owner isolation and revocation passed");
  } finally { await browser.close(); }
}

main().catch(error => { console.error(error); process.exitCode = 1; });
