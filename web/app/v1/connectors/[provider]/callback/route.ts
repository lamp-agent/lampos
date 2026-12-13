import { randomBytes } from "node:crypto";

const providers = new Set(["github", "google", "slack", "notion", "linear"]);
const mcpProvider = /^mcp\.[a-z][a-z0-9-]{0,19}$/;
const noncePattern = /^[A-Za-z0-9_-]{43}$/;

// Use the workspace origin for OAuth redirects. Only this flow's browser
// proof, state, code and optional issuer travel to the BFF. Runtime exchanges
// the code and stores the grant. The popup receives no account metadata.
export async function GET(request: Request, context: { params: Promise<{ provider: string }> }) {
  const { provider } = await context.params;
  const query = new URL(request.url).searchParams;
  const state = query.get("state") ?? "";
  const code = query.get("code") ?? "";
  const issuer = query.get("iss");
  const nonce = randomBytes(18).toString("base64");
  const headers = new Headers({
    "Cache-Control": "no-store",
    "Content-Type": "text/html; charset=utf-8",
    "Referrer-Policy": "no-referrer",
    "X-Content-Type-Options": "nosniff",
    "Content-Security-Policy": `default-src 'none'; style-src 'nonce-${nonce}'; script-src 'nonce-${nonce}'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'`,
  });
  const finish = (success = false) => {
    const title = success ? "Account connected" : "The account could not be connected";
    const hint = success ? "Return to Connections to review access." : "Return to Connections and start a new sign-in.";
    return new Response(`<!doctype html><html lang="en"><meta charset="utf-8">
      <meta name="viewport" content="width=device-width, initial-scale=1"><title>LampOS · ${title}</title>
      <style nonce="${nonce}">
        body{display:grid;place-items:center;min-height:100svh;margin:0;background:radial-gradient(ellipse at 50% 0%,#294343,transparent 70%),#101719;color:#f2fffa;font:16px/1.6 system-ui,sans-serif}
        main{padding:2rem;max-width:26rem}small{color:#b7ebd8;letter-spacing:.1em}h1{font-weight:550;letter-spacing:-.04em;line-height:1.2}p{color:#cbdbd7}
      </style><main><small>LampOS</small><h1>${title}</h1><p>${hint} You can close this tab.</p></main>
      <script nonce="${nonce}">
        history.replaceState(null,"",location.pathname);
        if (${success} && "BroadcastChannel" in window) {
          const updates = new BroadcastChannel("lamp-connector-updates");
          updates.postMessage("refresh");
          updates.close();
        }
      </script></html>`,
    { status: success ? 200 : 400, headers });
  };
  if (request.method !== "GET" || !(providers.has(provider) || mcpProvider.test(provider)) || !noncePattern.test(state) ||
      query.getAll("iss").length > 1 || (issuer !== null && !/^[!-~]{1,2048}$/.test(issuer)) ||
      query.has("error") || query.getAll("state").length !== 1 || query.getAll("code").length !== 1 ||
      !/^[!-~]{1,16384}$/.test(code)) return finish();

  const name = "lamp_oauth_connectors_" + state;
  const proof = (request.headers.get("cookie") ?? "").split(/;\s*/).filter(cookie =>
    cookie.startsWith(name + "=") || cookie.startsWith("__Host-" + name + "="));
  if (proof.length !== 1 || !noncePattern.test(proof[0].slice(proof[0].indexOf("=") + 1))) return finish();
  try {
    const url = new URL(`/bff/v1/connectors/${provider}/callback`, process.env.LAMP_APP_URL || "http://127.0.0.1:8080");
    if (!["http:", "https:"].includes(url.protocol) || url.username || url.password) return finish();
    url.searchParams.set("state", state);
    url.searchParams.set("code", code);
    if (issuer !== null) url.searchParams.set("iss", issuer);
    const response = await fetch(url, {
      headers: { Cookie: proof[0], Accept: "application/json" },
      cache: "no-store", redirect: "error", signal: AbortSignal.timeout(20000),
    });
    for (const cookie of response.headers.getSetCookie()) {
      if (cookie.startsWith(name + "=") || cookie.startsWith("__Host-" + name + "=")) headers.append("Set-Cookie", cookie);
    }
    if (!response.ok) return finish();
    const account = await response.json();
    return finish(account?.provider === provider && account?.status === "ACTIVE" && typeof account?.id === "string" && !!account.id);
  } catch {
    return finish();
  }
}
