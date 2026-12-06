# 06 · Declarative Custom Extension (`lamp-extension.yaml`)

Extend LampOS without recompiling the core binary by declaring a signed extension manifest that combines:

- Scoped remote MCP / HTTP tool mounts
- BFF card enrichers for rich interactive UI widgets (`<lamp-card>`)
- Scheduled proactive triggers (Pulse)

See [`docs/PLUGIN_DEVELOPMENT.md`](../../docs/PLUGIN_DEVELOPMENT.md) for the complete plugin contract and verification suite (`make plugin-e2e`).
