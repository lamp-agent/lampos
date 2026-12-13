export default {
  output: "standalone",
  agentRules: false,
  devIndicators: false,
  // Next's compression middleware buffers the BFF's flushed SSE frames.
  // Static assets can still be compressed by the deployment ingress.
  compress: false,
};
