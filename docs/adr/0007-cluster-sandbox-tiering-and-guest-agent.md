# 0007. Cluster sandbox placement, hibernation and guest RPC

## Decision

The computer control plane places each sandbox on a node. A node agent controls its local hypervisor. A generation-bound guest service handles commands, files and browser connections inside the sandbox. A portable workspace archive lets another healthy node restore the owner’s computer. The scheduler, lifecycle protocol and guest RPC are shared across development and deployment drivers.

| Component | Authority |
| --- | --- |
| Gateway and Runtime | Authenticated principal, session, agent delegation and operation lease. Desktop viewers enter through the authenticated gateway. |
| Scheduler | Healthy host selection, durable resource reservations, drain state and fleet-wide single-use worker allocation. |
| Lifecycle manager | Owner’s sandbox, transition generation, route, activity and published backup receipt. |
| Node agent and hypervisor | Instance creation, enforced limits, local snapshot data, guest transport and destruction. |
| Guest service | Workspace I/O, bounded command output, job receipts, browser access and guest activity. |

## Placement and cost

CPU is measured in millicores. RAM and disk are measured in bytes. A node heartbeat reports its configured capacity and usage outside scheduler reservations. PostgreSQL maintains outstanding reservations separately. This separation matters during reconciliation, because replacing charges with a node’s telemetry could admit two tenants into the same remaining capacity. Heartbeat expiry and administrative drain prevent new allocations. Neither event authorizes the destructive reuse of a possibly live guest.

A healthy host with the requested local cache takes precedence when all three resources fit. For other placements, bin packing favors already active hosts within a configurable utilization target, 75% by default. The score uses the busiest of projected CPU, RAM and disk. Above the target, admission chooses the smallest overshoot within physical capacity. Spread favors the smallest projected utilization. PostgreSQL charges the selected row conditionally and records the scoped operation in the same transaction. Replaying an active request returns its placement. Changing its resource request or trying to revive a released operation fails.

The stateless worker pool keeps a fleet target for ready workers and a hard total including preparation, execution and retirement. Acquiring an already prepared worker takes it out of the ready pool in one transaction. A separate reconciler fills shortages. Each assigned worker serves one operation and is destroyed after execution. Pending disposal stays charged until the node confirms removal. Hosts that stop responding can reduce usable capacity until they recover. The durable job receipt lets a retried request reattach to its original operation. Released reservation and worker receipts remain in PostgreSQL for late retries. Include this history in database storage estimates; ready-worker lookups and active quota counts use partial indexes.

Size a fleet from concurrent active workspaces, standby workers, retained local snapshots, host overhead and restore bandwidth. For a uniform workload, dividing each usable resource by its per-workspace charge and taking the smallest quotient gives an upper bound on hot workspaces per host. Concurrent cold wakes also consume temporary disk and object-store throughput. Registered user count alone does not supply these inputs.

New guest images include an unprivileged native launcher for skill scripts. For a script with ordinary arguments and empty input it starts the selected interpreter once. Structured input uses the existing Python bridge to preserve its serialized bytes. Old images keep their original execution path. The operation ID, command fingerprint and durable receipt remain valid across image upgrades.

## Tiering and recovery point

PostgreSQL stores the current tier, in-progress transition, cleanup state and published backup receipt in `computer_cluster_sandboxes`. Expiring activity leases live in `computer_sandbox_visits`. A downgrade checks for retained workspace, placement and reset records before dropping the cluster tables. [Cluster lifecycle migration](../../deploy/postgres/migrations/0004_computer_cluster.up.sql)

| Tier | Local state | Restore path |
| --- | --- | --- |
| HOT | Running instance on its assigned host. Active visits, jobs and streams participate in idle admission. | Route to the current generation. |
| WARM | A quiesced instance or host-local snapshot plus a published, verified workspace archive. | Resume locally if placement and the cache permit it. Otherwise restore the archive on an admitted node. |
| COLD | The archive and its database receipt remain. Local generations are retired; failed removals remain eligible for cleanup. | Verify and unpack the archive, boot a fresh generation and publish the route. |

The default idle thresholds are ten idle minutes for HOT to WARM and one hour spent in WARM before eviction to COLD. The lifecycle manager retains the original reservation throughout WARM. Local resume rechecks node health and capacity against this existing charge. Cross-node restore reserves the target separately and releases the original charge after the old instance is confirmed destroyed. A host that cannot acknowledge destruction continues to carry its reservation. Failed archival retains the local generation. Local wake preserves the process state supported by its hypervisor. Cold recovery restores portable files, including the guest’s durable job state. Live process memory, open network connections and an active browser tab are outside the portable tar archive.

The recovery point after host loss is the last successfully published backup. Writes in an active HOT interval can be newer than that receipt. A permanently busy guest can therefore have an arbitrarily old recovery point. A newly created guest can have no backup. Operators who require a shorter data-loss window need independently verified checkpoints at the required frequency.

Snapshots use a private object key containing hashes of the tenant/user pair, sandbox and compressed content. Before eviction the node rereads the compressed object and verifies its length and SHA-256. If the object is missing or corrupt, the node exports the frozen workspace again and verifies the replacement. An inaccessible store or an unconfirmed repair leaves the local copy in WARM. Restore validates tar members, size bounds and SHA-256 before handing the driver its verified staging file. Configure object retention against published references and provide enough staging space for concurrent transfers. [Archive implementation](../../computer/snapshot/archive.go)

## Drivers, trust and operating limits

A node with two Firecracker lanes uses `node.firecracker.rootfs` for both by default. Set `node.firecracker.worker_rootfs` to the absolute path of a separate trusted headless image to give single-use workers their own base while personal sandboxes retain the desktop image. Both backends use the configured kernel, jailer and node-wide UID allocation. Firecracker checks ownership and permissions on each selected base image and its parent directories.

For the Linux gVisor driver, configure Docker’s `runsc` runtime with `"--host-uds=all"` in its `runtimeArgs`. Guestd creates its Unix socket inside the per-instance control volume and the control relay opens it. Filtered guests connect to a second Unix socket in that volume and authenticate the guard using its instance-specific TLS certificate. Restrict that volume to the instance and keep host administration sockets outside all guest mounts. [gVisor host UDS configuration](https://gvisor.dev/docs/user_guide/observability/)

Docker development and Linux runsc deployments freeze containers for local WARM state. A paused Docker container retains RAM, and a size-limited tmpfs also consumes memory as files grow. The reservation remains charged; allocatable node capacity must also allow for the relay, hypervisor and host overhead. Firecracker supports host-local machine-state and memory snapshots, with guest RPC over vsock. Size local storage for the memory image as well as the workspace. Kernel, root filesystem, jailer, KVM and host cgroup support must be provisioned on Linux. The portability gate cross-builds the control plane and guest. Hardware-level boot, snapshot restore and latency require a capable host.

The default security profile requests 256 PIDs, 1,000 millicores, 1,024 MiB memory and a 1,024 MiB workspace. With `egress_mode: none`, guest processes have no external network interface. Guest identities and transport tokens are bound to the instance generation. Raw hypervisor, guest, CDP and desktop sockets belong inside the private computer plane. [Security profile](../../computer/security/spec.go)

Managed Docker, gVisor and Firecracker support `egress_mode: filtered` through a separate per-instance proxy. Set `node.egress_origins` in the administrator’s node configuration to 1–64 exact public HTTP or HTTPS origins on their standard ports, for example `["https://example.org"]`. The guest retains a loopback-only network namespace. The proxy checks each HTTP/1.1 request and redirect, rejects private, link-local and metadata addresses, and dials the public address it validated. SMTP ports 25, 465 and 587 are unreachable. For HTTPS the proxy terminates guest TLS using an origin-specific certificate and independently verifies the upstream server. Programs that require certificate pinning, HTTP upgrades or an arbitrary TCP tunnel cannot use this route. Configure identical origin entries on restore nodes. The archive carries the policy digest, and a mismatched policy stops the restore. For Docker and gVisor, allow 64 MiB and 100 millicores for the egress helper in addition to the normal control relay. [Egress implementation](../../computer/security/egress)

Use one compatible personal-computer profile throughout each controller’s eligible node fleet. When the controller grants personal `filtered` egress, every eligible personal backend must support that mode with the same origin list. Placement selects by capacity and locality. The heartbeat compares `worker_security` with the controller’s worker profile and carries no personal driver capability selector.

The Docker desktop profile runs Chromium as the unprivileged workspace user with its internal process sandbox disabled. The container or runsc instance and the node's network policy confine the browser. The Firecracker desktop starts Chromium with its internal sandbox enabled inside the microVM. CDP and the separate view/control VNC ports listen on guest loopback.

## Sandbox resource envelope

The cluster controller and node profile use the same `pkg/admission.SandboxEnvelope`. The default gives each guest 1 CPU, 1 GiB of RAM with swap disabled, 256 PIDs, a 1 GiB workspace and no routed guest interface. The disk ceiling covers the writable workspace. Each scratch mount has its own bound. The immutable image, trusted host-side control records and portable backups have independent storage accounting.

A managed Docker or gVisor fleet can use the following controller `personal_security` profile. Configure the matching HTTP(S) origin allowlist on each eligible node.

```json
{"cpu_quota_millicores":500,"memory_limit_mb":384,"disable_swap":true,"max_pids":128,"workspace_quota_mb":64,"egress_mode":"filtered","max_egress_bps":640000,"blocked_egress_ports":[25,465,587,8443]}
```

Docker and gVisor run the guest on loopback and enforce the CPU, memory, swap and PID limits through the container runtime. The workspace uses a size-limited tmpfs volume. In filtered mode all guest HTTP(S) egress goes through a dedicated relay. The trusted relay runs under runc. Its initializer installs a Linux TBF qdisc on its only outbound interface and drops its capabilities before accepting requests. The runsc workload uses the Unix socket on the per-instance volume and needs only guest loopback. The bandwidth limit is an aggregate outbound rate in bits per second, with a 10 ms burst allowance and a minimum burst of 16 KiB. The default is 8 Mbit/s. The relay rejects private and metadata destinations, ports 25, 465 and 587, deployment-blocked ports and origins outside the allowlist. The selected origins, port set and bandwidth ceiling must match on portable restore. Missing controller or traffic-control support prevents admission.

Firecracker boots with no routed NIC. Its fixed-size ext4 workspace bounds workspace writes. The guest receives the envelope's RAM and PID limits. A host cgroup limits VMM CPU, host tasks and RAM including 128 MiB of VMM overhead, with `memory.swap.max=0`. The driver checks host limits on launch and resume. In filtered mode, guestd forwards loopback HTTP proxy traffic to host CID 2, port 17382 over AF_VSOCK. The host serves the Firecracker UDS for that guest and charges its shared outbound byte budget in the proxy. The read-only config drive supplies the public TLS trust material. The private workspace state binds the snapshot to its configured origins, blocked ports and bandwidth ceiling.

Standalone `lamp-computerd --driver docker` always applies the shared envelope. `--sandbox-envelope` accepts the same JSON with `egress_mode` set to `none`. Workers and evaluation workspaces are disposable and use size-limited tmpfs. Persistent personal workspaces and filtered egress run on managed nodes. The Phase 3 loopback fixture can mount an ordinary personal Docker volume with `--dev-bearer --dev-personal-volume`. Its CPU, memory, swap, PID and network controls stay active. The evaluation guide lists the requirements for SWE-bench images. [Evaluation adapter guide](../../benchmarks/adapters/README.md#swe-bench-lite-and-verified)

## Verification

Placement tests exercise warm locality, stale or draining nodes, watermark behavior, resource shrink and concurrent capacity charges. The PostgreSQL suite uses independent pools on an isolated schema. The warm pool tests cover contention, single use, stale ownership and cleanup recovery. Lifecycle tests verify file survival across tier changes and placement on a second node after the first becomes unavailable. Guest RPC tests cover scoped files, command reattachment and streaming output.

Use the fleet ranking benchmark to measure candidate selection on a particular machine. It excludes database round trips, provisioning and model latency. Measure pool-hit latency, cold wake, concurrent load, RSS after pause and recovery time separately on representative deployment hardware. [Computer development and verification](../../computer/README.md)
