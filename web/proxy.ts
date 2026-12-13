import { NextResponse, type NextRequest } from "next/server";

// Next serializes config rewrites at build time. Resolve the origin at runtime
// so one standalone image can serve Compose and arbitrary Helm release names.
export function proxy(request: NextRequest) {
  const upstream = new URL(process.env.LAMP_APP_URL || "http://127.0.0.1:8080");
  if (!["http:", "https:"].includes(upstream.protocol) || upstream.username || upstream.password) {
    return new NextResponse(null, { status: 503 });
  }
  upstream.pathname = request.nextUrl.pathname;
  upstream.search = request.nextUrl.search;
  return NextResponse.rewrite(upstream);
}

export const config = { matcher: "/bff/v1/:path*" };
