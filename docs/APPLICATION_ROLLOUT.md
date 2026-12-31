# Upgrade LampOS and roll back with work in flight

Run the [application rehearsal](../deploy/tests/application_rollout.py) before replacing a
v1.10.0 `lampd` deployment with a v1.11.0 candidate. It opens both application versions
on one PostgreSQL 17 primary with pgvector and one Valkey 8 instance. The schema stays
at `0045` throughout. Each incoming process must serve the original sessions while the
outgoing process still owns a run.

## Run locally

The Linux SDK job also runs [the source rehearsal](../deploy/tests/rollout_from_sources.sh).
It checks the previous release tag against the SDK compatibility matrix and
builds both programs from source. With the tags and Python dependencies from
the [SDK guide](SDK_COMPATIBILITY.md), use
`bash deploy/tests/rollout_from_sources.sh > rollout.jsonl` from the repository
root. To check the exact binaries you intend to deploy, supply them below.

Use a Linux worker with Python 3.10 or newer, a local Docker socket and the images
`pgvector/pgvector:pg17` and `valkey/valkey:8-alpine` already available. Supply two
trusted Linux executables built for the worker. Record the source revisions and use
SHA-256 digests from your build records. From the repository root, run the following
command with the four variables set.

```sh
python3 -B deploy/tests/application_rollout.py \
  --previous "$LAMPD_110" --previous-sha256 "$SHA256_110" \
  --candidate "$LAMPD_111" --candidate-sha256 "$SHA256_111" \
  > rollout.jsonl
```

The command copies each executable to a private directory, checks both digests
before execution and verifies the exact version strings. It rejects identical
files. For exploratory runs you can omit both digest flags. The `inputs` record
then reports `digest_pins=false` and both measured hashes.

Each run creates its own data services, loopback ports and signing keys. It uses
two synthetic tenants with the same user ID, a local scripted model endpoint
per process and a local skill object fixture. No provider keys or existing database
addresses are needed. The script signals only its own child processes and removes
its containers and temporary files on success or a handled failure.

PostgreSQL and Valkey have Docker memory limits of 128 MiB and 32 MiB. Each
`lampd` process runs with `GOMAXPROCS=1` and a soft Go memory limit of 96 MiB.
On a systemd worker with cgroup v2, prefix `python3` with
`systemd-run -q --scope -p MemoryMax=240M -p MemorySwapMax=0 --` to bound
the client and both application processes together.

## Follow the handovers

| Stage | Work in progress | Required observation |
| --- | --- | --- |
| v1.10.0 | Write the first primary conversation turn. Start a tool turn on a second companion and enqueue a follow-up. | The queue is pending at lease epoch 0. The BFF stream contains the queue notice. |
| Upgrade to v1.11.0 | Start the candidate before sending `SIGTERM` to the previous process. Release its paused model response once readiness fails and liveness still succeeds. | The journal records release and reclaim at checkpoint 2. The candidate runs `current_time` and finishes the turn at checkpoint 5. |
| Roll back to v1.10.0 | On the candidate, enqueue another follow-up during a new tool turn. Send `SIGKILL` after the model has received a committed clock result. | A fresh previous-version process reclaims checkpoint 4 after the observed lease expiry. Its model receives the identical tool result once. It completes the turn and the follow-up. |

Both incoming processes must reject reuse of the bootstrap ticket, accept the
original owner token, preserve the session IDs and write a new primary turn with
the earlier answers in context. The client reconnects with the outgoing BFF
`Last-Event-ID`. The rehearsal checks the wire sequence, the view and snapshot,
the IM timeline and canonical history. It resubmits accepted operations with
their original idempotency keys and checks a second tenant's denied reads.

## Read the report

Require exit status 0 and a final `summary` record with `passed=true`. A missing
summary, a failed check or an interrupted run leaves the rehearsal incomplete.
Keep the entire JSONL report with the build records.

- Each `ready` record identifies the active application and storage versions.
- Each `handover` records the signal, lease epochs, checkpoint, BFF cursors and
  milliseconds to process exit and to the incoming model request. Both intervals
  start at the outgoing signal. The crash interval includes the lease wait.
- Each `verified` record compares completed runs, event totals and BFF rows
  with PostgreSQL. The final workload has seven completed runs including two
  queued turns, 18 canonical events and ten scripted model requests including
  the interrupted continuation. The primary head is 6 and the companion head is 12.

This proves compatibility for the supplied executables and this workload on one
host. The clock is read-only. Check external side effects separately. Use the
[0045 migration guide](UPGRADE_0045.md) for schema changes, the
[Helm rehearsal](KUBERNETES_ROLLOUT.md) for pod replacement and the
[restore drill](POSTGRES_RESTORE_DRILL.md) for database recovery. Measure
availability and client reconnects on the target deployment before setting an SLO.
