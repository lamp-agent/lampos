const app = process.env.LAMP_APP_URL || "http://127.0.0.1:8080";

export default {
  output: "standalone",
  // Next's compression middleware buffers the BFF's flushed SSE frames.
  // Static assets can still be compressed by the deployment ingress.
  compress: false,
  async rewrites() {
    return [{ source: "/bff/v1/:path*", destination: app.replace(/\/$/, "") + "/bff/v1/:path*" }];
  },
};
