# ADR 0015 — Paired personal workspaces

## Decision and scope

A user can give one coding session access to a directory on a paired Windows, macOS or Linux device. The user chooses the directory locally, approves the device in the workbench and attaches its mount to the session. Access lasts while the device serves the directory and the grants remain valid. File contents selected by the Agent can enter its tool receipts, model context and the session's artifact storage. Revocation governs future access. Previously committed receipts follow the platform's retention policy.

| Published sandbox policy | Workspace operations | Cloud operations |
| --- | --- | --- |
| `CLIENT_EDGE` | Tools enabled on the mount and granted to the Agent | Ordinary Agent tools under their individual grants |
| `HYBRID_EDGE_CLOUD` | The same workspace operations | Authorized cloud browser tools and declared stateless skill scripts |

Both policies require deployment and Agent tool grants. Only a directly initiated personal run on the bound session can acquire a workspace passport. The default mount is read-only. The device owner may enable the following operations for a foreground `lamp-edge up` invocation. Grant the corresponding tool names in both the deployment profile and the blueprint.

| Device option | Runtime tools | Device behavior |
| --- | --- | --- |
| Default | `edge_list_files`, `edge_read_file` | List a directory or read a regular file under the retained workspace root. |
| `--allow-write` | `edge_write_file`, `edge_delete_file` | Save a pre-edit recovery receipt. A write atomically publishes up to 2 MiB in the target directory. Git internals and protected credential paths are excluded. |
| `--allow-exec` | `edge_exec_command` | Review the command for each invocation. The passport binds the exact arguments, working directory, mount and lease epoch. The process starts in that directory under the device account. Default timeout is 30 seconds, maximum five minutes. Output is limited to 256 KiB per stream. |
| `--allow-preview-ports 3000,5173` | `edge_expose_port` | Open an authenticated HTTP or WebSocket preview of an explicitly shared service on 127.0.0.1. The session receives a private preview receipt and can obtain a short-lived launch URL. |

## Pair a device and read a file

1. Build the CLI with `go build ./cmd/lamp-edge` or `make build-all`. Run the following against your gateway, substituting its HTTPS origin.

   ```sh
   lamp-edge login --gateway https://gateway.example.org --device-name "My workstation"
   ```

2. Sign in to the workbench, open **Local devices**, and enter the displayed code. Compare the full public-key fingerprint with the CLI and approve it. The code expires after five minutes. The device proves possession of its private key to collect the pairing. An interrupted poll can retrieve its original enrollment during that window.

3. Start the foreground workspace service on the paired machine.

   ```sh
   lamp-edge up --workspace ./my-project --alias repo
   ```

4. Open a directly created coding session with a published `CLIENT_EDGE` or `HYBRID_EDGE_CLOUD` blueprint. Grant `edge_read_file` and/or `edge_list_files` in the blueprint and the deployment's profile for the session. In **Local devices**, select the online mount and attach it. Ask the Agent to read a known file by its path relative to the mounted root. File reads return up to 256 KiB and listings examine up to 256 entries. A truncation indicator identifies a partial result.

5. Stop sharing with Ctrl+C. Detach removes the current session's binding. Revoke the workspace or the entire device to invalidate access across sessions. To set up a new pairing, stop the foreground process, revoke the old enrollment in the workbench, run `lamp-edge logout` locally, then run `login` again.

The repository's `lamp.loopback.yaml` runs the gateway and runtime together and enables edge pairing. For this local HTTP fixture, use `--gateway http://127.0.0.1:8080 --insecure-loopback` on `login` and `--insecure-loopback` on `up`. Its registry and service keys are ephemeral. Restarting the fixture requires a new pairing. Its loopback model provides scripted responses. To have a real model select a workspace tool, enable `edge.enabled` in the combined development model profile or use a configured deployment.

To undo a remote write or delete, stop the foreground device service and run `lamp-edge restore --workspace ./my-project --alias repo --session "$SESSION" --mutation "$CHECKPOINT_ID"` using the checkpoint from the edit receipt. Review the path and target and safety digests. Repeat the command with `--approve-sha256` and the displayed digest to authorize that file restore.

## Trust and routing

* **Enrollment.** The CLI generates Ed25519 key material on the device. Unix validates owner-private permissions, and Windows validates an owner-restricted ACL. The registry records the public key and owner-approved identity. The CLI pins the runtime verification keys returned during TLS-protected enrollment. A signing-key rotation must retain a key trusted by the device until the user pairs again under the new keys. The advertised mount contains a display label. The absolute directory path stays in the local profile.
* **Connection.** The device signs a fresh, one-use gateway challenge together with its device ID and mount advertisement. It opens an outbound WebSocket and accepts yamux streams. Each workspace request uses its own authenticated stream. An approved preview stream forwards traffic to its exact loopback port. An individually blocked stream can coexist with other active streams. All share the bandwidth and failure domain of the underlying TCP connection. [yamux](https://github.com/hashicorp/yamux)
* **Admission.** Runtime records the device, mount and current Agent revision for the run. The optional `target_edge_device_id` and `target_mount_id` on the request must agree with the session binding. A retry preserves the original admission. The signed operation binds the tenant, user, session, Agent revision, run, lease epoch, tool call, operation and relative path. Its expiry is bounded by both the parent grant and 60 seconds. The receiving device checks its own owner, mount, enabled capabilities and pinned key before performing the requested operation.
* **Files.** The device retains an `os.Root` while serving. It uses root-relative lookups, validates the opened handle, and rejects special files, linked files and path traversal. Choose a directory whose contents and mounted filesystems you control. These file APIs confine filesystem operations performed through the root. A local command uses the operating-system permissions of the account running the device CLI. Its initial working directory is resolved beneath the mounted root. Review the executable and every argument with those permissions in mind. [Go's traversal-resistant file APIs](https://go.dev/blog/osroot)
* **Replicas.** SQL stores registration, revocation and the session binding. Valkey maps the tenant, owner and device to an ingress ID and connection generation. The gateway refreshes its 30-second route every 10 seconds. Conditional update and removal protect a new connection from an old gateway's delayed close. Runtime looks up the ingress ID in the configured gateway map first and then in the shared Valkey directory. It resolves the private origin and makes an authenticated internal RPC. The serving gateway checks current ownership, binding and lease before releasing file data.
* **Connection loss.** The CLI obtains a fresh challenge and reconnects with bounded exponential backoff. A transient read failure can resolve a new route within the configured grace period, including on another gateway. Repeating a read has no write side effect. A file edited locally during the interruption may yield newer bytes on retry. An offline device past the grace period causes the read to fail.

## Replicated deployment

Apply the ordered PostgreSQL migrations through `0027_cognitive_graph_memory` and use the same writable database and Valkey directory on gateway and runtime replicas. Durable split-runtime execution uses PostgreSQL. Use the established role-specific service signers and public JWKS. Advertise a stable private HTTPS origin per ingress instance behind the public TLS gateway and allow WebSocket upgrade on the public connect route.

```yaml
edge:
  enabled: true
  reconnect_grace: 10s
  discovery_ttl: 30s
```

Set `LAMP_EDGE_GATEWAY_ID` to a unique ID per gateway and `LAMP_EDGE_ADVERTISE_URL` (or `edge.advertise_url`) to the internal origin of that replica. Each gateway renews its registration every third of the discovery TTL and removes it during drain. A crashed replica expires after one TTL. Deployments can pin individual IDs in `edge.gateways` on callers. The embedded memory fixture can omit the directory. All device management paths are specified in the [Agent API](../../api/openapi/v1/agent-api.yaml). Browser management uses the authenticated [BFF](../../api/openapi/v1/bff.yaml).
