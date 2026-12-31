// Load the production-exported home page and its assets without a server.
// Register the fixture or disposable BFF route after this one so it wins.
const assert = require("node:assert/strict");
const path = require("node:path");

module.exports = async (page, origin) => {
  assert(["localhost", "127.0.0.1", "[::1]"].includes(new URL(origin).hostname));
  await page.route("**/*", async route => {
    const url = new URL(route.request().url());
    if (url.origin !== origin || route.request().method() !== "GET") return route.abort();
    if (url.pathname === "/") return route.fulfill({ path: path.join(__dirname, "../.next/server/app/index.html") });
    if (/^\/_next\/static\/[a-zA-Z0-9._~%/-]+$/.test(url.pathname)) {
      return route.fulfill({ path: path.join(__dirname, "../.next", url.pathname.slice("/_next/".length)) });
    }
    if (/^\/(icon[\w.-]+|manifest\.json)$/.test(url.pathname)) return route.fulfill({ path: path.join(__dirname, "../public", url.pathname) });
    return route.fulfill({ status: 404 });
  });
};
