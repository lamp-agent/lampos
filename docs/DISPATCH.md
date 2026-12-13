# LampOS durable dispatch

Use identical dispatch policy on every Runtime connected to the same writable
PostgreSQL primary. A service with one worker and a second replica with one
worker can execute two immediate children of the same parent concurrently.
One parent's queued children remain serial, except for explicitly admitted
swarm members.

```yaml
dispatch:
  max_workers: 8
  tenant_max_workers: 32
  queue_capacity: 128
  cluster_max_workers: 0
durable:
  poll_interval: 1s
scheduler:
  ready_transport: dual
  ready_shards: 1
```

## Capacity

| Setting | Default | What it limits |
| --- | ---: | --- |
| `max_workers` | 4 | All concurrent durable leases in this Runtime process |
| `tenant_max_workers` | max(32, max_workers) | Delegated running children and immediate reservations per live tenant, summed across replicas |
| `queue_capacity` | 16 | Queued child reservations per live tenant, summed across replicas |
| `cluster_max_workers` | 0 | Optional extra ceiling on delegated work across live tenants. Zero disables this extra ceiling |

The tenant and fleet settings apply to delegated work. Root turns, scheduled
jobs and maintenance still occupy local slots. A reservation admits a child
to the ready set. It does not guarantee an idle executor. Model, tool and
business quotas apply independently. Drill workers retain an isolated budget
per synthetic owner, defaulting to their dedicated executor capacity.

Immediate children reserve before task creation. Queued children may use only
slots left after immediate reservations. Workers prefer expired leases, then
foreground work from tenants with fewer active children, then enqueue order.
This favors underused tenants without promising a fixed service share. A busy
tenant lock can be skipped up to three times per poll. The SQL transaction
rechecks the selected budget under an advisory lock. An expired lease retains
its slot through takeover, which advances its epoch.

Existing runs retain their recorded admission cap. A worker also applies its
current ceiling to new claims. Reducing capacity lets existing leases finish.
Configure every replica consistently before relying on a tighter fleet cap.
To retain the previous aggregate child limit, set `cluster_max_workers` to
the former `max_workers`. This opts back into serialized fleet admission.
The waiting queue is now per tenant.

## Direct session writer budget

Session advisory locks need a dedicated pool connected to the same writable
primary. Set `LAMP_POSTGRES_DIRECT_DSN` when the transaction DSN goes through
a transaction pooler. Reserve database slots for normal transaction pools,
listeners, maintenance, other clients and emergency access **before** computing
the writer budget. The following values illustrate one possible allocation.

```sh
export LAMP_PG_LOCK_POOL_BUDGET=720
export LAMP_PG_LOCK_POOL_REPLICAS=120
export LAMP_PG_LOCK_POOL_MAX_CONNS=32
export LAMP_PG_LOCK_POOL_WAIT_TIMEOUT=10s
```

Count all concurrent Runtime and Realtime processes, including surge and
terminating replicas still holding connections. A combined lampd counts once.
A split gateway pointing at Runtime has no writer pool. With this example,
each process gets `min(32, floor(720/120)) = 6` sockets and retains up to
four idle connections. At 60 Runtime and 30 Realtime replicas the maximum
is 540 direct writer sockets, down from 2,880 with the unconfigured default.
The writer pool opens sockets on demand. The independent pgx transaction pool
still uses `LAMP_PGPOOL_MAX_CONNS` and needs separate capacity planning.

* Counts accept 1–65,535. Supply the budget and the peak replica count
  together. Startup fails if any process would get fewer than one socket.
  Omitting both leaves only the per-process limit, which defaults to 32.
* This is static sizing. Set the same values on every participating process.
  Enforce the declared peak in deployment policy. During an upgrade allow
  for old binaries retaining their original 32-socket limit until drained.
  During a live resize, budget for both generations before scaling out.
* The local durable scheduler takes at most the smaller of `max_workers` and
  the writer pool size. Other callers share these sockets. The optional
  timeout (1 ms to 1 hour) applies to borrowing a pool connection. A busy
  session key releases the socket and retries under the original request
  deadline. Running callbacks keep their original deadline and ownership
  probe. Without a configured timeout the caller sets the borrow deadline.
* A borrow timeout maps to HTTP 429 with `session_write_limited` and
  `Retry-After`. A durable worker releases an unadmitted lease, preserves the
  checkpoint and pauses that local slot for 250 ms. The next claim advances
  the lease epoch without spending a crash takeover.

Monitor `lamp_pg_lock_pool_connections` by instance and state. The
`waiting` gauge counts pending borrowers, including connection establishment.
Compare `in_use` to `limit` and watch the histogram
`lamp_pg_lock_pool_acquire_ms` with `lamp_pg_lock_pool_rejected_total`.
Borrow duration includes failed attempts and excludes time executing the
protected operation. The rejection counter excludes caller deadlines.

## Ready hints and rollout

Set `scheduler.ready_transport` and `scheduler.ready_shards` in both the
Scheduler and Runtime configurations. These settings also work in lampd.

1. Deploy the new binaries with the compatible defaults. The Scheduler sends
   the original Pub/Sub hint and a stream entry after a committed batch.
   New Runtimes read both, and old Runtimes continue receiving Pub/Sub.
2. After all consumers support streams, choose `streams` to remove the
   legacy subscription. Choose `pubsub` for the old notification path and
   its default 100 ms Runtime poll interval.
3. In `dual` and `streams` the Runtime defaults to a one-second SQL sweep.
   Set `durable.poll_interval` explicitly to tune the latency of recovering
   unannounced work. A successful local admission wakes its own worker
   immediately. A saturated Runtime also asks peers for help through a
   coalesced stream hint. Pending submissions use a single in-memory slot.

The stream payload is always `ready=1`. Keys rotate among 1–16 logical
shards with the same Valkey hash tag. Each holds at most 128 entries with a
two-minute TTL refreshed atomically on append. Each Runtime uses a dedicated
blocking connection and its own cursor per shard. All Runtimes follow all
shards in one XREAD. These partitions bound replay history and do not split
SQL ownership or distribute writes across Valkey cluster nodes.

Receivers combine bursts within 12 ms. A reconnect retains the last cursor.
A restart replays recent hints. Trimming, a failed publication, or losing all
of Valkey may delay scheduling until the next SQL sweep. Only the normal
lease transaction can claim work. Use Scheduler's `ready_hint_errors` in the
JSON metrics view to track failed Pulse notifications.

## Reproduce

Use a disposable PostgreSQL 17 database with pgvector installed in public
and a test Valkey instance. Set `LAMP_TEST_POSTGRES_DSN` and
`LAMP_TEST_VALKEY_ADDR` before running the following checks.

```sh
go test -race -count=1 -run 'TenantDispatch|DispatchCluster|PostgresDispatch|DurableChildCapacity' ./harness/store
go test -race -count=1 -run 'DurableReplicaSlots' ./harness/engine
go test -race -count=1 -run '^TestReady|^TestRunReadyAcrossReplicas' ./scheduler ./gateway
```

### Local capacity exercise

The opt-in test uses one disposable schema and eight independent Runtime
fixtures in one Go process. Allow up to 16 session writer and 24 transaction
connections, plus one fixture administration connection. It uses the
Loopback provider and requires only the disposable PostgreSQL database.

```sh
export LAMP_TEST_DISPATCH_SCALE=1
go test -p 3 -race -count=1 -v -run '^TestPostgresDispatchScale$' ./gateway
GOMAXPROCS=4 go test -p 3 -count=3 -v -run '^TestPostgresDispatchScale$' ./gateway
```

The first wave blocks 16 model calls while 16 siblings wait. The test
checks two writers per Runtime, four active parents per tenant, one
running child per parent and the SQL queue counts. It verifies the
caller deadline and the pool timeout separately. The timed wave begins
after all 32 blocked and queued tasks finish. One producer submits 64
additional delegated tasks through `DynamicHarness.Spawn` across the
eight instances. Workers execute concurrently during submission. Timing
ends on a SQL check of completion at a 10 ms polling interval.

Three runs on WSL Ubuntu 24.04, PostgreSQL 17 in local Docker,
`GOMAXPROCS=4`, race instrumentation disabled, produced these samples.

| Sample | Saturated borrow, 150 ms limit | Submit 64 | First submit through last completion | Tasks/s |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 151.2 ms | 1,082 ms | 1,136 ms | 56.3 |
| 2 | 150.7 ms | 955 ms | 1,021 ms | 62.7 |
| 3 | 151.4 ms | 810 ms | 854 ms | 74.9 |

All 96 tasks in each run completed on the first lease. Serial submission
dominated the measured time. Treat these values as a local regression
reference. Production sizing, multi-host scaling, primary failover and chaos
testing require separate trials. The existing
`TestPostgresAdmissionAcrossPoolsAndDisconnect` exercises loss of one lock
holder. `TestRunReadyAcrossReplicasAndValkeyDisconnect` checks missed wake
recovery after a Valkey disconnect.
