# LampOS run checkpoint upgrades and private tool continuations

Runtime writes its checkpoint, tool proposals, canonical event sequence and
stream metadata under the existing PostgreSQL lease fence in one transaction.
The same checkpoint format is used by the memory fixture. No new table is
required. The checkpoint stays private to the run. Public APIs expose its
step and phase only.

## Rolling a fleet forward on a compatible database

**Database schema versions and run checkpoint versions are independent.**
The reader-first procedure below requires both releases to accept the same
database schema and enforce the same authorization rules. The
[0041 upgrade](UPGRADE_0041.md) requires a write freeze and a full
drain. Stop the old fleet before migration and start the new fleet with v1
writes after migration. Do not use the checkpoint flag to mix those releases.
The [startup gate](../pkg/lifecycle/schema.go) checks the schema version,
its minimum compatible binary and structural sentinels. It cannot fence a
process already running. See the [0043 rollout](UPGRADE_0043.md) for the
order in which to replace workers during canary settlement. During the
[0044 rollout](UPGRADE_0044.md), keep new calendar subscriptions and signed
workflow alerts off until the entire fleet understands their inputs.
The [0045 history index](UPGRADE_0045.md) supports 0044 and 0045
processes. Drain the old offline workers before allowing a replacement of
generated guidance. This upgrade keeps the existing checkpoint format.

For a compatible database, the original reader still rejects unknown
checkpoint fields. Upgrade readers first.

1. Deploy the new Runtime with `LAMP_RUN_CHECKPOINT_WRITE_VERSION=0` on
   every replica. Ordinary runs still write the unversioned format. Wait for all
   old workers, including jobs running the combined `lampd`, to drain.
   The v0 writer omits private replay and new personal account bindings.
   Keep personal connector and owner-mounted MCP operations paused until v1
   writes are active. An unbound proposal cannot inherit a later grant.
2. Set `LAMP_RUN_CHECKPOINT_WRITE_VERSION=1` and roll the replicas again.
   This is the default for fresh installations. A v1 writer promotes each
   v0 run at its next successful step. Workers in the first wave can read v1
   and preserve its marker and optional fields.
3. If rollback is needed after enabling v1, roll back to a v1-capable
   reader that accepts the deployed database. Setting the write version back
   to 0 cannot downgrade existing v1 checkpoints. Keep a compatible worker
   available for parked runs.

Within v1, additive top-level fields must be optional to safe execution.
Readers preserve those fields across writes, including fan-out barriers.
Unknown fields within typed dispatch contracts remain invalid. Changes
that require new behavior need a new checkpoint version and a reader-first
rollout. Workers skip runs with a newer version at claim time. The affected
session retains its ordering constraints. A compatible worker must resume it.

### Remote jobs and consecutive failures

Runtime v1.5 keeps the count of consecutive failed contacts in the existing
`remote_failures` checkpoint field. A replacement worker continues the same
count. Keep the setting identical across workers. Add `durable.max_remote_failures`
to shared YAML only after all config readers have been updated. Earlier
workers cap the stored counter at six and cannot enforce this limit.

The default is 60 failed contacts. Zero selects the default and positive
values from 1 through 255 set an explicit ceiling. The first delay is one
second. Delays double to a maximum of one minute. A healthy `RUNNING` poll
resets the counter. The limit does not cap job duration or consume the
crash takeover allowance. Synchronous tools retain their stricter retry rules.

If a submission reply is lost, Runtime uses the same operation key and
rechecks authorization. A subsequent refusal cannot settle the original
operation. Once a job ID is known, recovery polls that job even if the
first response already described a terminal result. A failing final
workspace capture cannot extend the budget by observing the same result.

For an unresolved interactive write, inspect the external ledger before
dismissing the specific action. Its recovery decision allows only `REJECT`.
This closes the pending call without starting the write again. It does
not undo an external effect or prove that it failed. An unavailable host
can prevent replay of a nested command or an earlier decision. In that
case, and for exhausted workspace captures or unattended remote retries,
Runtime stops the run. Check the operation before submitting new work.
An unresolved writer keeps speculative reads fenced. Ordinary authorized
reads remain available.

### Business event briefings

On a compatible schema, upgrade Runtime to support v2 first, then Scheduler,
then Gateway. For a developer-managed `EVENT_STREAM`, the
[Scheduler](../scheduler/pulse_runs.go) inserts a v2 checkpoint in the same
transaction that queues the briefing. This prevents a v1 worker from
claiming the run and ignoring its analysis-only restriction. Keep a
v2-capable Runtime available until the last briefing finishes. Ordinary
runs still default to v1. Leave `LAMP_RUN_CHECKPOINT_WRITE_VERSION` at
`1` or unset. The flag accepts only `0` and `1`.

## Enable encrypted continuations

For a persistent deployment, provision `LAMP_REASONING_KEYS` only to Runtime
replicas (or combined `lampd`). Use a stable, dedicated secret with the same
JSON layout as the other envelope key rings. Its `active` field names a
key in `keys`, whose values are base64 encodings of 32 random bytes each.
Keep the value out of YAML, shell history, logs and source control. Provide
the same ring on all replicas. Never reuse signing or credential-wrapping
keys. A missing ring disables durable private replay. An invalid ring fails
startup. The single-process memory fixture can use a fresh ephemeral ring.

For rotation, first distribute the new key as a secondary key, then make it
active across the fleet. Keep the previous key until at least one hour after
the last worker stopped sealing with it. Revoking it earlier discards the
corresponding optional state on resume.

- Only a validated assistant tool batch can produce a continuation. Each
  record binds the tenant, owner, Dot, session, application, lineage, Agent
  revision, memory generation, run, model step, producing lease epoch and
  expiry. A later lease can read an earlier committed record. Provider
  adapters additionally verify the endpoint, credential, model, assistant
  text and ordered tool calls. See [provider replay rules](../providers/CONTINUATIONS.md).
- The authenticated AES-256-GCM envelope uses an independent data key per
  record. A record accepts at most 256 KiB of provider state. The checkpoint
  carries at most 32 recent records and 1 MiB of serialized replay data.
  Each record expires one hour after creation. A suspended run may retain
  expired ciphertext until it advances or is canceled. The expiry limits use,
  not physical deletion from backups.
- An unavailable key, incompatible model or changed memory generation falls
  back to authorized public history and committed tool receipts. A missing
  continuation never authorizes new work or repeats a completed effect.
  Completion, failure, cancellation and quarantine clear the private field.
- Run history, SSE events, memory, ordinary JSON serialization and model
  summaries do not contain the replay state. Prompt reservations account for
  its size. Native model behavior depends on the provider and selected model.

## Align tool trials with Runtime

For standalone `lamp-evolved`, set the same mode in the Runtime and
offline worker configurations before running evolution on a suite with
tool checks, including `expect_no_tool_calls: true`. Merge this field
into the existing `durable` mapping.

```yaml
durable:
  tool_continuation_mode: checkpoint
```

The field asserts the behavior of the writer. Runtime derives that
behavior when the field is absent and rejects a conflicting declaration
at startup. For PostgreSQL, use the following combinations.

| Checkpoint writer | Runtime `LAMP_REASONING_KEYS` | `tool_continuation_mode` |
| --- | --- | --- |
| v1 (default) | Valid dedicated ring | `checkpoint` |
| v1 | Absent | `disabled` |
| v0 during a compatible upgrade | Absent or valid | `disabled` |

Keep the ring on Runtime. Each isolated `checkpoint` trial uses its own
temporary key. Both modes run tool fixtures through the durable engine.
`disabled` turns off private state replay while preserving visible tool
receipts. Embedded evolution in `lampd` derives the local Runtime mode.
Standalone workers rely on the shared declaration. Omitting it fails
tool-suite evolution with `tool_replay_not_configured`. Creator evaluations
and text-only campaigns still run. Finish or stop active tool campaigns
before changing modes. See [campaign recovery](RSI_ITERATION.md#tool-replay-policy)
and [creator receipts](CREATOR_EVAL.md#工具续接回执).

## Verification

Run the following from the repository root with Go 1.24+ and a race-capable
toolchain. Set `LAMP_TEST_POSTGRES_DSN` to an isolated PostgreSQL test
instance with pgvector for the two-pool claim and cancellation checks.

```sh
go test -race ./harness/engine ./harness/store ./gateway ./pkg/crypto/envelope \
  -run 'Test(PrivateContinuation|RunCheckpoint|CheckpointEvolution|CheckpointRuntime|PayloadCipher|ToolContinuationPolicy|EmbeddedToolReplay|ToolTrialRejectsSharedQueue|CreatorToolContinuationReceipts)'
```

The native transport test uses a local Responses SSE fixture. It exercises
two workers, repeated provider call IDs, key revocation, memory changes,
legacy mode, cancellation and public-history isolation. It does not establish
an improvement in real model completion rates.

`TestCreatorToolContinuationReceipts` checks the two modes across a tool
call and a follow-up. Its Arena subtest also needs
`LAMP_TEST_ARENA_SEPARATE_DSN` pointing to a separate disposable database
and `LAMP_TEST_VALKEY_ADDR` for an isolated Valkey instance.
