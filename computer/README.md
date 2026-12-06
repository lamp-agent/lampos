# Computer cluster

lamp places persistent personal computers and single-use skill workers on private compute nodes. A sandbox has a stable owner and logical workspace. Its node and instance generation can change when the controller restores a backup.

## Build on Windows and macOS

With Docker Desktop running Linux containers on Windows, build the native node from PowerShell. Its default Docker endpoint is the local `docker_engine` named pipe.

```powershell
go build -o .\lamp-computerd.exe ./cmd/lamp-computerd
.\lamp-computerd.exe --cluster-config C:/lamp-dev/node-a.json
```

On macOS use `go build -o ./lamp-computerd ./cmd/lamp-computerd` and `./lamp-computerd --cluster-config ./node-a.json`. The driver looks for Docker Desktop and OrbStack Unix sockets. Set `DOCKER_HOST` if your local Linux engine uses a different socket. The three-process example below supplies the configuration and environment for both platforms. On a POSIX shell with Go and Make, `make cross-build` checks Windows amd64, macOS amd64/arm64 and Linux amd64/arm64.

## Try placement and recovery locally

From the repository root, use Go 1.24 or newer and run the deterministic two-node recovery test. It writes a workspace file, hibernates and archives the sandbox, drains the original node, and verifies the same bytes after waking on another node.

```sh
go test -race -v ./computer/lifecycle -run '^TestTiersPreserveWorkspaceAcrossNodes$'
go test -race ./computer/scheduler ./computer/guestd ./computer/snapshot
go test -race -v ./computer/node -run '^TestRemoteNodeMTLSAndInstanceTunnel$'
```

For real database contention tests, set `LAMP_TEST_POSTGRES_DSN` to a disposable PostgreSQL 17 database on which the test identity can create private schemas. For object-store tests, provide a disposable private bucket, endpoint and credentials through `LAMP_TEST_S3_ENDPOINT`, `LAMP_TEST_S3_BUCKET`, `LAMP_TEST_S3_REGION`, `LAMP_TEST_S3_ACCESS_KEY` and `LAMP_TEST_S3_SECRET_KEY`. The signed S3 tests accept an optional `LAMP_TEST_S3_SESSION_TOKEN`. Use `-v` to see exactly which external-service checks ran.

```sh
go test -race -v ./computer/scheduler ./computer/lifecycle ./computer/snapshot
```

## Data residency and erasure

The controller uses the platform PostgreSQL primary for both placement and user records. Provision the user through the gateway before the first wake. Passwordless bootstrap grants and tenant applications accept `data_region`. A business user inherits the application region. The implicit region is `default`. Set `node.data_region` in each node configuration and `control.pool.data_region` for the single-use worker pool. An existing node ID cannot switch regions. New placements, warm resumes, retries and speculative wakes all require a matching region. A preferred node in another region is ineligible even if no local capacity remains.

The scheduler sends a signed workload for `computerd` to the owner's home controller. Keep its journal on durable storage and configure the same host membership on the scheduler and all Hands clients. When erasure starts the controller fences new work, disconnects viewers and waits for in-flight work. It retires assigned workers, destroys current and pending personal generations and clears the archive and local job receipts. An offline node keeps the operation pending until destruction is confirmed. Retain the hashed erasure marker and generation fences to reject late requests across restarts. The development bearer does not authorize this operation.

## Start two local nodes

`lamp-computerd --cluster-config FILE` starts one controller or one node per process. For a disposable local deployment, use a migrated PostgreSQL database, a private S3-compatible bucket and three separate local directories. The example uses Linux or macOS paths. On Windows use absolute drive paths such as `C:/lamp-dev/control-jobs` for `job_dir` and `state_dir`.

Save the controller configuration as `control.json`.

```json
{
  "role": "control",
  "listen": "127.0.0.1:18083",
  "dev_bearer": true,
  "control": {
    "id": "local-control",
    "job_dir": "/tmp/lamp-dev/control-jobs",
    "nodes": {"node-a": "http://127.0.0.1:18101", "node-b": "http://127.0.0.1:18102"},
    "pool": {"fleet": "local-workers", "target_ready": 1, "max_workers": 2}
  }
}
```

Save this node configuration as `node-a.json`. For `node-b.json`, change the listen port to `18102`, the node ID to `node-b`, and the state directory to `/tmp/lamp-dev/node-b`. Use the same bucket and controller address on both nodes.

```json
{
  "role": "node",
  "listen": "127.0.0.1:18101",
  "dev_bearer": true,
  "node": {
    "id": "node-a",
    "state_dir": "/tmp/lamp-dev/node-a",
    "driver": "mock",
    "control_url": "http://127.0.0.1:18083",
    "capacity": {"cpu_millis": 4000, "memory_bytes": 4294967296, "disk_bytes": 8589934592},
    "s3": {"endpoint": "http://127.0.0.1:9000", "bucket": "lamp", "region": "us-east-1"}
  }
}
```

Set the following environment variables in the corresponding process environments. Keep the generated values private and retain each node’s guest key across restarts.

| Processes | Environment |
| --- | --- |
| Controller | `LAMP_CLUSTER_PG_DSN` for the writable PostgreSQL primary and a private `LAMP_HANDS_TOKEN` for authorized local Hands clients. |
| Controller and nodes | A second, distinct `LAMP_CLUSTER_NODE_TOKEN` for loopback node RPC. |
| Each node | `LAMP_CLUSTER_GUEST_KEY` containing standard base64 of at least 32 random bytes. `LAMP_S3_ACCESS_KEY` and `LAMP_S3_SECRET_KEY` must grant access to the example bucket. Temporary S3 credentials also need `LAMP_S3_SESSION_TOKEN`. |

Use a separate terminal for each process.

```sh
go run ./cmd/lamp-computerd --cluster-config control.json
go run ./cmd/lamp-computerd --cluster-config node-a.json
go run ./cmd/lamp-computerd --cluster-config node-b.json
```

The controller serves `GET /healthz` at `http://127.0.0.1:18083`. The capacity query below verifies that both nodes have registered. Point a development Hands client at the controller’s origin to exercise the normal API. To use real containerized guests, build the images from the repository root. Set `driver` to `docker_dev`, `desktop_image` to `lamp-cluster-desktop:dev` and `worker_image` to `lamp-cluster-worker:dev` on each participating Docker host.

```sh
docker build -f computer/images/ubuntu-desktop/Dockerfile -t lamp-cluster-desktop:dev .
docker build -f computer/images/headless-worker/Dockerfile -t lamp-cluster-worker:dev .
```

To run the signed process-level acceptance test on Linux, install Python 3, OpenSSL and curl with AWS SigV4 support. Use a local Docker daemon that can start the two guest images and the test’s PostgreSQL 17 and MinIO containers. Each run creates a temporary CA, service identities, database and bucket. The test registers two compute nodes, runs three separate single-use workers, verifies local WARM resume and checks the archived bytes against the database receipt. After stopping the original node, it restores the workspace on its peer and replays a completed guest command through a replacement controller with an empty job directory. The command’s execution counter must stay at one. The test then verifies that both drained nodes return all resource reservations.

```sh
docker build -f deploy/minio/Dockerfile -t lamp-cluster-minio:dev .
python3 deploy/tests/phase7_cluster.py
```

The two node processes use distinct identities, state directories and guest generations on one Docker daemon. The test reports three signed submissions to already prepared workers. Each timing starts at submission and ends on receipt of the terminal result, including 10 ms status polling. The output also gives the elapsed time for each complete client process. WARM and cold-read measurements include the guest command and its output verification. Use `--help` to select locally built or mirrored images.

For deployment across machines, disable `dev_bearer`, set the node and controller URLs to HTTPS and supply their `tls.cert_file`, `tls.key_file` and `tls.ca_file`. Use certificates with DNS or IP names matching their private origins. The controller certificate has the URI SAN `lamp://cluster/controller`, and each node certificate has `lamp://cluster/node/<node-id>`. Configure the controller’s `runtime_url`, role-specific computerd signer and public workload JWKS for the authorized Hands endpoints. [Workload key setup](../deploy/identity/README.md)

Before stopping the three processes, stop submitting new work and drain the participating nodes. Allow active jobs and desktop visits to finish. If personal workspaces must survive node removal, complete their backup and cold eviction while the old nodes are still reachable. The controller keeps unconfirmed destruction on its cleanup list. Inspect the resource ledger and the pool counters before sending Ctrl+C or SIGTERM to the node processes, then stop the controller. Retain the job and node state directories, node keys, database and object bucket for restart. Process shutdown closes listeners and background loops; recovery of previously committed placements uses these retained records.

## Storage and workload placement

Apply the repository’s PostgreSQL migrations to the cluster primary. Migration 0004 stores sandbox transitions in `computer_cluster_sandboxes` and active visits in `computer_sandbox_visits`. The same migration stores node heartbeats, capacity reservations, worker slots and fleet policy. Configure the same writable primary and private object bucket across controller replicas. Each physical compute node needs a stable ID, a private control-plane connection and a local driver. [PostgreSQL migrations](../deploy/postgres/migrations)

Hands job receipts use the selected controller’s durable `job_dir`. When running multiple controllers, give each a stable ID and its own persistent job directory. Configure the same controller IDs in every controller’s `control.hosts` and the gateway/runtime Hands host map so calls and receipt lookups for the same owner reach the same controller. To replace a controller, recover its ID and journal together. Sandbox placement and worker reservations remain shared in PostgreSQL. [Hands owner routing](../api/hands/affinity.go)

| Setting | Operational meaning |
| --- | --- |
| CPU, RAM and disk | Set the allocatable budget after host, hypervisor and transport overhead. Scheduler CPU uses millicores; memory and disk use bytes. |
| `binpack` / `spread` | Bin packing favors active hosts within its target waterline. Spread minimizes the highest projected resource utilization. Neither policy admits a request beyond a hard resource limit. |
| Heartbeat TTL and drain | Heartbeat expiry removes a host from new placements. Administrative drain persists across heartbeats. A drain gives an operator time to handle resident generations. |
| Warm and cold idle timeouts | The default is ten idle minutes before pausing a HOT sandbox, then one hour in WARM before local eviction. A failed backup leaves the source in place. |
| Fleet ready target and maximum | These bound prepared workers and total workers across replicas. A worker belongs to one stable job operation after admission. Provisioning and retirement run asynchronously. Replicas sharing a fleet must agree on its limits. |

For each sandbox the lifecycle controller retains its reservation while WARM. A successful local wake reuses it. Moving to another node briefly requires both reservations, until the old guest’s destruction is confirmed. Pausing a Docker guest freezes its processes and keeps their memory. Cold workspace archives preserve files and durable guest job records. A process killed during a HOT interval can lose writes made since its last successfully published backup.

An operator connected to the cluster’s PostgreSQL primary can inspect the capacity ledger for maintenance.

```sql
SELECT node_id, data_region, draining, last_heartbeat, active_sandboxes, reservations,
       cpu_capacity, other_cpu, reserved_cpu,
       memory_capacity, other_memory, reserved_memory,
       disk_capacity, other_disk, reserved_disk
FROM computer_nodes
ORDER BY node_id;

SELECT fleet, state, count(*)
FROM computer_pool_slots
WHERE fleet = 'local-workers' AND state <> 'released'
GROUP BY fleet, state;

SELECT sandbox_id, tier, phase, last_activity, warm_at
FROM computer_cluster_sandboxes
ORDER BY last_activity DESC
LIMIT 25;
```

To drain a named node, call the scheduler’s `SetDraining` operation or update that node’s `computer_nodes.draining` value through the administrative database connection. New work moves to eligible peers. Existing generations keep their reservations until the controller confirms retirement. A later heartbeat preserves the drain flag.

## Isolation and drivers

The mock driver supports deterministic validation. Docker development uses a Linux Docker Engine, including the Linux VM provided by desktop Docker on Windows and macOS. Docker’s quota-limited workspace, cgroup limits and network isolation must be available to start the guest. Linux gVisor additionally requires the configured `runsc` runtime. Linux Firecracker requires KVM, its jailer, a trusted guest kernel and root filesystem, and delegated host cgroup resources. Keep the hypervisor socket and guest transport private to each node. [Driver contracts](drivers/drivers.go) · [Cluster architecture and recovery guarantees](../docs/adr/0007-cluster-sandbox-tiering-and-guest-agent.md)

The default profile disables guest network egress. A filtered policy blocks private networks, cloud metadata and outbound SMTP. Drivers reject filtered egress unless its restrictions can be enforced for arbitrary guest processes. Set hardware limits for commands as well as guest file APIs. A workspace RPC size limit alone cannot bound files created by a workload through its shell.

## Measure on your hardware

```sh
go test -run '^$' -bench BenchmarkRankFleet -benchmem ./computer/scheduler
go test -run '^$' -bench BenchmarkPostgresReadyWorkerCycle -benchtime=200x ./computer/scheduler
```

The first benchmark ranks 32 and 1,024 candidate nodes in memory. The second uses the disposable PostgreSQL database above and a simulated worker backend. In a local WSL Linux/amd64 run with PostgreSQL 17 and an i9-13900KF, 200 sequential claims on already prepared workers measured 2.83 ms at p50 and 3.90 ms at p95. A full prepare/claim/retire cycle averaged 18.08 ms with that backend. Provisioning a real hypervisor, competing controllers, snapshot transfer and guest-visible latency require separate measurements. Compare cold recovery times across representative archive sizes, node bandwidth, disk speed and concurrent wakeups.

With the release Ubuntu desktop and headless worker images, the Docker process test submitted three signed Python jobs to distinct, already prepared workers. Submission to receipt of the terminal result took 58.9, 40.8 and 55.6 ms (median 55.6 ms, 10 ms between status polls). All three exceeded the 30 ms end-to-end target. In a separate paired test inside the release headless guest, the native launcher took 14.84 ms at the median for a short Python job over 14 samples. The controller, client, nodes and PostgreSQL shared one physical host in the process test. These measurements cover different parts of a request.
