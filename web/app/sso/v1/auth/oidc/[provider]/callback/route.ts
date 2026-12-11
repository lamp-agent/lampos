import { randomBytes } from "node:crypto";
import { tokenKey } from "../../../../../../../lib/gateway";

const appOrigin = process.env.LAMP_APP_URL || "http://127.0.0.1:8080";

const pageHeaders = {
  "Cache-Control": "no-store",
  "Content-Type": "text/html; charset=utf-8",
  "Referrer-Policy": "no-referrer",
  "X-Content-Type-Options": "nosniff",
};

// Register /sso/v1/auth/oidc/<provider>/callback as the provider's web redirect URL.
// The BFF still owns proof-cookie validation, the code exchange and token issuance.
export async function GET(request: Request, context: { params: Promise<{ provider: string }> }) {
  const { provider } = await context.params;
  const url = new URL(request.url);
  const state = url.searchParams.get("state") ?? "";
  const headers = new Headers(pageHeaders);
  const nonce = randomBytes(18).toString("base64");
  headers.set("Content-Security-Policy", `default-src 'none'; script-src 'nonce-${nonce}'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'`);

  const failure = () => new Response(
    '<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>LampOS sign-in</title><main><h1>Single sign-on could not finish</h1><p><a href="/">Return to sign-in</a></p></main></html>',
    { status: 400, headers },
  );

  if (request.method !== "GET" || !/^[A-Za-z0-9_-]{1,64}$/.test(provider) ||
      !/^[A-Za-z0-9_-]{43}$/.test(state) || url.search.length > 8193) return failure();
  const cookieName = "lamp_oauth_oidc_" + state;
  const proof = (request.headers.get("cookie") ?? "").split(/;\s*/).filter((cookie) =>
    cookie.startsWith(cookieName + "=") || cookie.startsWith("__Host-" + cookieName + "="),
  ).join("; ");
  if (!proof) return failure();

  try {
    const callback = new URL("/bff/v1/auth/oidc/" + provider + "/callback", appOrigin);
    callback.search = url.search;
    const upstream = await fetch(callback, {
      headers: { Cookie: proof, Accept: "application/json" },
      cache: "no-store",
      redirect: "error",
      signal: AbortSignal.timeout(25000),
    });
    for (const cookie of upstream.headers.getSetCookie()) headers.append("Set-Cookie", cookie);
    if (!upstream.ok) return failure();
    const { access_token, refresh_token } = await upstream.json();
    if (typeof access_token !== "string" || !access_token || typeof refresh_token !== "string" || !refresh_token) return failure();

    const session = JSON.stringify(JSON.stringify({ access_token, refresh_token })).replaceAll("<", "\\u003c");
    return new Response(
      `<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>Opening LampOS</title><main><p>Opening your workspace…</p><p><a href="/">Return to LampOS</a></p></main><script nonce="${nonce}">sessionStorage.setItem(${JSON.stringify(tokenKey)}, ${session});location.replace("/");</script></html>`,
      { headers },
    );
  } catch {
    return failure();
  }
}
