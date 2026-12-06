# ADR 0004. Durable run steps and delegated identity

**Status** Accepted for Phase 4

A model turn can last seconds, while a computer operation can last hours. Waiting for every turn to finish makes release time depend on the longest command. Killing a worker and repeating its last command can repeat a side effect. The runtime needs a recoverable record of both the conversation and the work already handed to another host.

## Run ownership and recovery

PostgreSQL is the authority for the run, its current lease and its checkpoints. A run belongs to one tenant, user, Dot and session. Each claim assigns an instance ID, increments the epoch and sets an expiry using the database clock. The owner renews every five seconds by default. A peer may claim an expired lease after fifteen seconds by default. Database availability, poll interval, eligible work and available workers determine the observed handoff time.

| Event | Decision |
| --- | --- |
| New message | Commit a queued run. A client can safely retry with the same scoped idempotency key and input. The HTTP request can then end. |
| Step completes | Verify ownership, epoch, unexpired lease, prior checkpoint and session head. Commit the checkpoint, canonical events, head and associated journal entries together. The next worker loads that checkpoint. |
| SIGTERM | Fail readiness, stop claiming and finish the current step. Release remaining runnable work for immediate pickup. Idle workers exit as soon as the claim loop stops. |
| Step exceeds drain deadline | Cancel the step and heartbeat. Attempt fenced release with a short independent cleanup budget. A database outage leaves the old lease to expire. Default step grace is 20 seconds. |
| SIGKILL, partition or frozen process | Renewal stops. A peer claims eligible work at a higher epoch. Delayed writes, lease renewal and new computer operations under the old epoch are rejected. |
| Remote command in progress | Commit its job ID, park in `WAITING_REMOTE_JOB` and release the worker. A later claim polls the assigned Hands host. A timer also releases the lease until its wake time. |
| Result of a side effect is uncertain | Park in `WAITING_APPROVAL` for reconciliation. Operators can inspect the host or external system. The workbench supports inspection and cancellation. |

Only a committed step advances the checkpoint. A model request interrupted before its output commits may be submitted again and incur another provider charge. A tool intent is committed before an effect with an ambiguous outcome. For Hands jobs the operation ID is stable across attempts. Repeating the submission after a lost response retrieves the same job, provided owner, session, run and request match. The host writes its receipt to a private persistent volume before starting work and preserves its terminal result. After a host crash, an unfinished receipt with an unknown outcome is marked interrupted. Cancellation fences future steps and authorizations. An external command already admitted may still complete.

## Authentication and delegation

The development fixture accepts a handle or a local device identifier on a loopback, in-memory, single-process installation. A shared rack binds a one-time bootstrap ticket to a tenant and immutable user ID. The device identifier or handle selects the mapping. Redemption provisions the user, Dot, permanent primary session and refresh credential transactionally. The access token lasts 15 minutes. Refresh credentials are opaque, stored by digest and rotated on use. The initial ticket is consumed once.

Each service role has a distinct Ed25519 signing key and a SPIFFE-formatted service URI. The recipient pins the issuer to a public key in its configured JWKS, checks token type, expiry and audience, and authorizes the caller for the RPC method. A computer host may request a lease check. A gateway may submit a run. A public access token cannot authorize either internal operation. Production deployments distribute private role seeds independently and protect service traffic in transit. These JWTs use SPIFFE-formatted identifiers with application-managed keys. Provisioning and rotation are documented in the [key setup guide](../../deploy/identity/README.md).

The Runtime derives a grant from the authenticated owner, canonical session and effective server profile. Its agent passport has immutable user `sub`, tenant, bounded scopes and nested `act` records. Each actor identifies the Dot, parent, session, run, epoch and spawn depth. A child must connect to the actual parent, remain inside its scopes and respect the depth ceiling. A durable child stores the validated parent grant metadata. Recovery reconstitutes that lineage and signs for the newly claimed epoch. Private keys, refresh tokens and signed passports stay outside checkpoints.

The default passport lifetime is five minutes. Runtime rotates a live passport one minute before expiry and verifies the lease before issuing or returning it. Computerd verifies its own audience, caller role, delegated owner, session, relevant tool or skill and sandbox lane. It also asks Runtime to recheck the current fence before admitting an agent operation. Manual desktop actions use a separate, narrowly scoped user-control credential issued by Gateway. A personal desktop stays on its assigned host.

## History and clients

The workbench submits durable messages and watches a per-session journal. Its history query returns canonical conversation events and a journal watermark from one snapshot. The history sequence and journal sequence have separate cursors. SSE replay and live reads use the same journal. A reconnect presents the last applied journal ID and retrieves greater IDs in order. Two independent reconnect attempts can retrieve the same frame, so a client persists its own applied cursor. Polling trades database reads and a short delivery delay for simpler cross-replica recovery. Compaction changes the model projection while scrollback remains available.

The persistent deployment requires PostgreSQL 17 for the Phase 4 state machine. Valkey accelerates authorized windows. Memory mode exercises the same run transitions within one process and loses state on process exit. The Web call control is reserved for Phase 5.

## Verification

The scheduler tests exercise empty drain, step-boundary handoff, timeout and a frozen holder. Memory and PostgreSQL store tests exercise stale fences, cross-owner reads, cancellation and transaction rollback. The process test starts two Runtime binaries and a signed Gateway against PostgreSQL, sends real SIGTERM and SIGKILL, checks the recovered epoch, canonical tool result and SSE cursor, and measures idle exit. The HTTP and Hands suites check one-time ticket races, JWT rotation, grant attenuation, job receipts and session-scoped computer operations.

[Process recovery test](../../deploy/tests/phase4_recovery.py) · [Scheduler](../../harness/durable/) · [PostgreSQL migrations](../../deploy/postgres/migrations/) · [Workbench](../../web/README.md)
