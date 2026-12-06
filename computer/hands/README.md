# Hands computer service

Hands runs separately from the model providers and the agent runtime. The runtime supplies an authenticated owner and the lane declared in the authorized skill. The worker lane runs one script in a prewarmed container. Releasing a worker destroys the container and its temporary workspace before the pool refills. Managed nodes supply each owner's persistent personal workspace at `/home/lamp/workspace` and serialize desktop operations. [Managed computer setup](../README.md)

## Run a standalone Linux Docker worker or evaluation host

```sh
docker build -f computer/images/worker/Dockerfile -t lamp-worker:dev computer/images
docker build -f computer/images/desktop/Dockerfile -t lamp-desktop:dev .
# Inject LAMP_COMPUTERD_ED25519_SEED into the service from its secret store.
export LAMP_IDENTITY_JWKS_FILE=/etc/lamp/identity.jwks.json
export LAMP_RUNTIME_URL=https://runtime.internal.example
go run ./cmd/lamp-computerd -host-id hands-a -listen 127.0.0.1:8092 -job-dir /var/lib/lamp-hands/jobs
```

Set `-bundle-endpoint`, `-bundle-bucket` and `-bundle-region` to the runtime's S3 artifact store. The service reads its S3 credentials from `LAMP_S3_ACCESS_KEY`, `LAMP_S3_SECRET_KEY` and the optional `LAMP_S3_SESSION_TOKEN`. Standalone Docker hosts cache verified downloads under `<job-dir>/skill-bundles-v1` and use `-bundle-cache-bytes` to set the default 256 MiB capacity. Local development processes can share a service-owned directory through `LAMP_SKILL_BUNDLE_DIR`. The combined development launcher uses an in-memory store shared by the publisher and the mock computer service.

The controller uses the local `/var/run/docker.sock`. Place the controller on the Docker host or give its container the socket and a host-shared `LAMP_HANDS_LOCK_DIR`. Run one controller per Docker daemon. Give each host a stable ID. For several hosts, configure the same sorted membership with `-hosts hands-a,hands-b` and use `api/hands.HomeHost` in the router. Clients route authorized requests to their assigned host.

For deployments across machines, terminate TLS on the private endpoints and restrict inbound service traffic to runtime and gateway. Configure the computerd Ed25519 seed and the deployment's public JWKS. Each request must carry a workload credential for computerd and a matching delegation for the user, session and requested operation. The runtime confirms the active run and lease epoch before Hands admits an agent request. Gateway user-control grants cover desktop lifecycle and viewing. The default listener is loopback. The `-driver mock` option supplies an in-memory backend for development. A loopback-only fixture can explicitly select `-dev-bearer` and set `LAMP_HANDS_TOKEN`.

The default pool has two single-use workers. Standalone Docker uses the shared sandbox envelope for every worker and evaluation. The defaults reserve one CPU, cap memory at 1 GiB with swap disabled, limit processes to 256 and cap the temporary workspace at 1 GiB. The network mode is `none`. To adjust the limits, pass `--sandbox-envelope` with a JSON object such as `'{"cpu_quota_millicores":500,"memory_limit_mb":512,"max_pids":128,"workspace_quota_mb":256}'`. For personal workspaces or access to approved external sites, deploy a managed node. [Sandbox envelope and egress settings](../../docs/adr/0007-cluster-sandbox-tiering-and-guest-agent.md)

The Phase 3 smoke fixture enables an ordinary Docker personal volume with `--dev-personal-volume`, `--dev-bearer` and a loopback listener. This development volume preserves the browser profile across desktop restarts. CPU, memory, swap, PID and network limits also apply to the fixture. Persistent workspace quotas in production require a managed node.

## RPC

`POST /v1/hands/sandbox-lease/speculative-wake` accepts a bounded hold for an authorized personal computer. Runtime sends its workload credential and a separate 15-second `lamp-speculative-wake+jwt` grant bound to the owner, session, Agent, published revision and `hold_ms`. Computerd calls Runtime's `CheckLease` with `computer:personal:speculative_wake` to recheck the live policy and workspace fence. The request carries no draft or run ID. This grant cannot start jobs, control a desktop or renew a run lease. The development bearer route does not support pre-warming.

The default hold is 90 seconds. The wire range is 1 to 300,000 milliseconds. A host under pressure returns `{"accepted":false}` and committed operations retain priority. Repeated hints cannot extend the same speculative hold.

`POST /v1/hands/workspace/snapshot` operates on the authenticated session directory in its owner's personal computer. A live Runtime lease can capture a checkpoint. For restore and clone, Gateway signs the complete request, including source and destination session IDs and the selected manifest digests. Restore uses a safety manifest from the destination session. Unrelated active jobs or interactive leases return HTTP 409 for a destructive operation. Retry the same operation ID and arguments after the computer is idle. The guest keeps compressed blobs, manifests and operation receipts on its private portable disk, allowing a replacement node to finish a retry after cold migration.

`POST /v1/hands/run` accepts `bundle_digest`, `skill_name`, `script_rel_path`, `sandbox_lane`, scoped session metadata, optional arguments, JSON stdin, declared `LAMP_SKILL_*` environment values and a deadline. The authenticated service headers bind the tenant and user. The computer service verifies the archive and skill name, then runs the declared script from the protected bundle directory. An installed digest can serve another session on the same guest. Python, Node.js and shell scripts run with their session directory as the working directory. The result includes the exit code, stdout, stderr and a truncation flag. Each output stream is bounded at 64 KiB. A deadline applies in the controller and inside the container.

Durable Runtime turns submit declared scripts, authorized desktop commands and browser actions that can change state to `POST /v1/hands/jobs/attach-or-start` with a stable `idempotency_key` and `session_id`. The response includes a `job_id`. A replacement Runtime replica can submit the same request again or call `POST /v1/hands/jobs/get` with the job and session IDs. Hands checks the authenticated owner, run, active lease and tool grant on every signed request. Changing the input under the same key returns HTTP 409. A skill receipt must match the declared path, execution lane and exact bundle digest.

For recorded browser actions, the passport supplies the run identity and the job key identifies the action. The internal `trace` field travels separately from model-visible browser data. A replay requires the personal computer lane, the declared browser grant and the exact skill bundle. Guestd receives target domains and JSON input and controls the session tab. The fixed replay program receives no browser credentials or generic CDP endpoint. A verified `workflow` receipt with exit code 75 lets Runtime resume at the failed step. The standalone Docker CLI and mock drivers lack this private guestd channel and reject workflow execution.

Mount `--job-dir` on persistent storage on the assigned Hands host. Hands records the request fingerprint before execution and stores the bounded result there. An observed nonzero child exit produces `FAILED` with the exit code and output. A later desktop status refresh can fail independently of that result. If the controller restarts, the driver disconnects, or a deadline expires after dispatch and completion cannot be confirmed, the receipt is `INTERRUPTED`. The command may already have had an effect. Reattaching with the same key returns the existing receipt. Preserve this directory with the host's workspaces when migrating or restoring a host. Receipts are retained for retries and can contain private command output. The mock driver uses memory unless a job directory is configured.

`POST /v1/hands/desktop` supports status, start, stop, pause, exec, install, navigate, snapshot, click, type, select, press, download, extract, screenshot, cdp, view, takeover and release. The terminal takes a program and its argument vector. Package installation uses pip in the owner's workspace. Browser snapshots return the accessibility tree. Screenshots return PNG data in base64. Direct CDP supports document, accessibility and navigation inspection.

View and takeover issue distinct, owner-bound leases. The gateway relays the corresponding `GET /v1/hands/desktop/stream/{lease}` binary WebSocket to a noVNC-compatible client. The read-only listener enforces view-only access inside the desktop. A single takeover lease permits control. Stream expiry, release and stop close active connections. The CDP and VNC listeners bind to the container's loopback interface.

## Personal computer tool grants

Set `computer_access: true` on the intended server profile and add the individual tools to `tool_names`. Each invocation uses the authenticated owner's persistent desktop.

| Tool | Arguments | Result |
| --- | --- | --- |
| `computer_terminal` | `command` and an optional relative `path` for `ls` | Runs one of `pwd`, `whoami`, `date`, or `ls`. |
| `computer_exec` | An executable name or path in `command`, plus an optional array of literal `args` | Returns the exit code, bounded stdout and stderr, and a truncation flag. Granting this tool also permits an installed shell as the executable. |
| `computer_install` | `args` containing up to 32 Python package names or exact `name==version` pins | Runs pip into the owner's workspace. Package availability follows the desktop network policy. |
| `computer_browser_screenshot` | An empty object | Captures a viewport PNG. The response is JSON with `mime_type` and base64 `data`. The runtime stores large responses as session-scoped artifacts. |
| `computer_browser_select` | `selector`, `value` | Selects an option by its value. |
| `computer_browser_press` | `selector`, `key` | Focuses the element and sends Enter, Tab, Escape, Space or an arrow key. |
| `computer_browser_download` | `selector` | Activates a download link or button. |
| `computer_browser_extract` | `selector` | Returns bounded visible text as untrusted page data. |

`go test -race ./computer/hands` exercises the mock lifecycle and authenticated HTTP contract. To run the real image smoke test on a disposable Linux Docker host, build both images first and run `LAMP_TEST_HANDS_DOCKER=1 go test -race ./computer/hands -run TestDockerWorkerResetAndPersistentVolume`.

## Evaluation workspaces

For the SWE-bench image requirements and operator workflow, see the [evaluation adapter guide](../../benchmarks/adapters/README.md#swe-bench-lite-and-verified).

Enable `--enable-eval` on the assigned evaluation computer host. Each evaluation gets its own desktop-image container and temporary filesystem, keyed by the authenticated owner, session and run. The evaluation lane always uses Docker network mode `none`. Close the workspace after grading. Idle expiry and controller recovery also remove abandoned evaluation containers.

The private POST routes under `/v1/hands/eval/` are `setup`, `action`, `read`, `probe` and `close`. The runtime workload and agent passport bind each request to a live lease for its owner, session, run and agent revision. Candidate commands and reads require an `eval:action:<tool_name>` grant. Fixture setup, independent grader reads and cleanup require `eval:sandbox:setup`, `eval:sandbox:probe` and `eval:sandbox:close` respectively. Setup accepts up to 32 UTF-8 files, 64 KiB per file and 256 KiB total. An optional page names a staged passive HTML file. Actor actions support writing a file, clicking an element and entering text.

Use `file_exists`, `file_sha256` or `file_text` on relative workspace paths, and `dom_exists` or `dom_text` on a tag, class or ID selector. Form controls return their current value. The `command_exit` getter runs the image's fixed `/usr/bin/test -f` on the selected file and returns its process exit status, 0 for a regular file and 1 for an absent file or directory. To check both the signed RPC and OSWorld grading against Chromium and the local images, run `LAMP_TEST_HANDS_DOCKER=1 go test -race ./computer/hands ./benchmarks/adapters/osworld -run 'TestDocker(Eval|OSWorld)'`.
