// node --test web/tests/connectors-callback.cjs
// Load the Next route in memory and exercise it against a loopback BFF.
const assert = require("node:assert/strict");
const { randomBytes } = require("node:crypto");
const { once } = require("node:events");
const { readFileSync } = require("node:fs");
const { createServer } = require("node:http");
const { join } = require("node:path");
const { test } = require("node:test");
const ts = require("typescript");

test("OAuth popup discloses only one flow's proof, state, code and optional issuer", async t => {
  const route = join(__dirname, "../app/v1/connectors/[provider]/callback/route.ts");
  const { outputText } = ts.transpileModule(readFileSync(route, "utf8"), {
    compilerOptions: { module: ts.ModuleKind.ESNext, target: ts.ScriptTarget.ES2022 },
  });
  const { GET } = await import("data:text/javascript;base64," + Buffer.from(outputText).toString("base64"));
  const state = randomBytes(32).toString("base64url");
  const proof = randomBytes(32).toString("base64url");
  const name = "__Host-lamp_oauth_connectors_" + state;
  const flow = name + "=" + proof;
  const cookie = "session=private; " + flow + "; unrelated=private";
  const expired = name + "=; Path=/; Max-Age=0; Secure; HttpOnly";
  const code = "example-code+/=&";
  const issuer = "https://auth.example/org";
  const calls = [];
  let status = 200;
  const server = createServer((req, res) => {
    const url = new URL(req.url, "http://localhost");
    calls.push({ path: url.pathname, query: [...url.searchParams], cookie: req.headers.cookie, auth: req.headers.authorization });
    res.writeHead(status, { "Content-Type": "application/json", "Set-Cookie": [expired, "other=private"] });
    res.end(JSON.stringify({ id: "private", provider: url.pathname.split("/")[4], status: "ACTIVE" }));
  });
  const old = process.env.LAMP_APP_URL;
  t.after(() => {
    if (old === undefined) delete process.env.LAMP_APP_URL;
    else process.env.LAMP_APP_URL = old;
    server.close();
    server.closeAllConnections();
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  process.env.LAMP_APP_URL = "http://127.0.0.1:" + server.address().port;

  async function callback(provider, params, browserCookies = cookie) {
    const url = new URL("https://workspace.example/v1/connectors/" + provider + "/callback");
    url.search = new URLSearchParams({ state, code, redir: "https://elsewhere.example/" }).toString();
    for (const [key, value] of params) url.searchParams.append(key, value);
    const r = new Request(url, { headers: { Cookie: browserCookies, Authorization: "Bearer private" } });
    const response = await GET(r, { params: Promise.resolve({ provider }) });
    const html = await response.text();
    for (const value of ["example-code", state, proof, "private", "elsewhere.example"]) assert(!html.includes(value));
    assert.match(html, /history\.replaceState/);
    assert.equal(response.headers.get("cache-control"), "no-store");
    assert.equal(response.headers.get("referrer-policy"), "no-referrer");
    return response;
  }
  for (const provider of ["github", "mcp.github"]) {
    const params = provider.startsWith("mcp.") ? [["iss", issuer]] : [];
    const result = await callback(provider, params);
    assert.equal(result.status, 200);
    assert.deepEqual(result.headers.getSetCookie(), [expired]);
    assert.deepEqual(calls.pop(), {
      path: "/bff/v1/connectors/" + provider + "/callback", query: [["state", state], ["code", code], ...params],
      cookie: flow, auth: undefined,
    });
  }
  for (const invalid of [
    ["mcp.1invalid", []], ["unknown", []], ["github", [["code", "duplicate"]]],
    ["github", [["state", state]]], ["mcp.github", [["iss", issuer], ["iss", issuer]]],
    ["github", [["error", "access_denied"]]], ["github", [], "session=private"], ["github", [], cookie + "; " + flow],
  ]) assert.equal((await callback(...invalid)).status, 400);
  assert.equal(calls.length, 0);
  status = 409;
  assert.equal((await callback("github", [])).status, 400);
  assert.equal(calls.length, 1);
});
