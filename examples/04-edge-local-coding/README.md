# 04 · Local Coding via `lamp-edge` (Controlled Read/Write, Subprocess Exec & Preview)

Pair your local workstation with your cloud LampOS Gateway without exposing inbound ports.
`lamp-edge` establishes an outbound Ed25519-authenticated Yamux tunnel and enforces:

- **Opt-in write mode (`--allow-write`)** with pre-mutation shadow checkpoints (instant rollback/rewind)
- **Opt-in command allowlist (`--allow-exec`)** rejecting raw shells and binding exact `argv` SHA-256 digests in the signed Edge Passport + HITL approval
- **Opt-in loopback preview tunneling (`--allow-preview-ports`)** so you can inspect local dev servers directly from the LampOS Workbench

## Run

```bash
chmod +x start-edge.sh
LAMPOS_URL=http://127.0.0.1:8080 ./start-edge.sh /path/to/your/repo
```
