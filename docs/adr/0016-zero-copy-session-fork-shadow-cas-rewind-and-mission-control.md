# ADR 0016 — Session branches, workspace rewind and Mission Control

## Decision

A session has a physical event high-water mark and a user-visible head. Forking freezes a view of the source conversation at a specified event. Rewinding selects a different visible head while preserving every committed event. A workspace checkpoint can bind the same boundary to a verified tree of regular files. Mission Control gives the owner one view of work across Agents and one place to resolve outstanding interactions.

## Conversation history

The store records the immediate fork origin, fork sequence, root execution profile and ordered intervals of source event sequences. A child owns its future events. For example, a grandchild forked at 8 can see events 1–6 from its grandparent, 7–8 from its parent and its own events from 9 onward. Creating it inserts a session and interval metadata. It copies zero event payloads. Frozen intervals keep their meaning when an ancestor later rewinds, diverges or is archived. The child retains the source Agent and restrictions, and uses the currently published blueprint at execution.

History pagination, model context and cache fills read the same interval projection, capped at the active head. Compaction uses a visible summary and the uncovered tail. Cache keys include the lineage revision. Background memory extraction advances from the fork point using evidence authored on the active local path. Previously committed owner memory, sent messages and other external effects have their own lifecycle.

The head may move forward over a retained suffix to redo a rewind. Appending on the rewound path seals its prefix and allocates the next physical sequence above the existing high-water mark. Sequence gaps in that view are expected. The old suffix remains in canonical storage. Fork the original path before diverging when both alternatives need to remain selectable as sessions.

The owner controls the timeline of personally opened primary and task sessions and their forks. Delegated child runs, externally attributed business sessions and group rooms retain their execution provenance. Their authorized work and pending actions appear in Mission Control.

## Files and receipts

Both cloud guestd and the local CLI use the same shadow snapshot engine. A manifest records each portable relative path, mode, size, modification time and SHA-256 digest. The compressed blob store deduplicates identical file content. The service stores manifests by digest and maps checkpoint IDs to digests in receipts. The database stores ownership, session, exact sequence, run and step when applicable, workspace target, changed paths, line counts and warnings. A branch sees only the eligible ancestor checkpoints that existed when it forked.

The shadow store lives in service-private state outside the writable checkout. In the cloud it travels with the portable computer workspace. On Edge it lives in the paired user's private device profile. This placement protects snapshots even when the checked-out project contains a user-controlled `.lamp` directory. Included file bytes stay on the selected computer during capture and restore. The cloud workspace backup follows the computer's normal migration policy.

Capture honors nested `.gitignore` rules and excludes `.git`, `.lamp`, `node_modules`, `.venv`, `vendor`, `dist`, `target` and `__pycache__`. Individual files above 25 MiB produce warnings. The walker also enforces tree and manifest limits. Restore verifies pinned digests and confines access through retained directory handles. It preserves excluded paths and checks for intervening changes before replacing or removing tracked files. Duration depends on the included file count, byte volume and storage.

Cloud file-mutating tool dispatch captures a baseline and saves the resulting checkpoint at the canonical step boundary, including writes dispatched inside Code Mode. The user can materialize an eligible cloud checkpoint in a separate session directory with `fork_workspace: true`. A plain conversation fork carries its permitted history. File restore requires a checkpoint for the requested boundary.

## Owner controls and recovery

Under `/v1/agent-api/sessions/{session_id}`, read `checkpoints` or post to `rewind/preview` to inspect the active head, revision and available checkpoint. Post to `fork` with `seq_no`, or to `rewind` with `target_seq_no` and a mode. Use a stable `operation_id` per action. Supply the preview's `expected_revision` and `expected_head_seq_no` to detect another browser tab advancing the session. Repeating an operation with the same payload resumes it. Reusing its ID for a different request returns a conflict.

| Mode | Conversation | Workspace |
| --- | --- | --- |
| `CONVERSATION_ONLY` | Select the requested head, including an eligible redo point | Keep current files |
| `WORKSPACE_ONLY` | Keep the current head and its account of the failed approach | Save a safety checkpoint and restore the selected files |
| `BOTH` | Publish the requested head once file restoration succeeds | Save a safety checkpoint, then restore and verify the target |

Runtime fences active runs before admitting a rewind. A pending operation prevents competing writes and admissions to the affected session. The store journals each phase. Hands operations have stable IDs and receipts so a retry can reconcile an interrupted file restore. Only the final database commit publishes the new head and completes the operation. While a restore is pending, clients should inspect `timeline-operations/{operation_id}` and retry the original request. To recover pre-rewind files, submit a files-only rewind selecting the returned safety checkpoint ID and its sequence. Safety receipts remain available to their originating session after a conversation rewind.

If restoring the cloud files repeatedly conflicts with an independent edit, or the source of a pending clone is damaged, the owner can send `DELETE` to the operation with `acknowledge_uncertain_workspace=true`. Hands serializes this decision with the original operation. A durable completion receipt yields `COMPLETED` even if the original response was lost. Otherwise Hands seals the operation ID against future execution, and Runtime records `ABORTED`. An incomplete cloned session is archived. Abandoning a restore retains the previous conversation head and its safety checkpoint. The user should inspect the files before continuing, as some individual writes may already have completed. A cloud host that cannot yet confirm the fence must be recovered before writers can resume. For a lost Edge device, the owner can revoke or detach its mount and use the explicit acknowledgement to release the session while recording the local disk outcome as unknown.

For an Edge workspace, pair and attach the directory first. Stop the foreground `lamp-edge up` process before running either local timeline command. Substitute the same local directory, alias and session used at pairing.

```sh
lamp-edge checkpoint --workspace ./repo --alias repo --session "$SESSION"
# Choose a file rewind in the workbench, then use its operation ID on this device.
lamp-edge restore --workspace ./repo --alias repo --session "$SESSION" --request "$OPERATION"
lamp-edge up --workspace ./repo --alias repo
```

The local invocation authorizes the write. The CLI verifies the bound device and mount, matches the target against its privately pinned manifest, saves a safety snapshot and sends signed receipts. The conversation head advances after verification of the device's restore receipt. Each file edit made through an opted-in Edge mount also creates a device-local recovery receipt. The owner can review and restore that file with `lamp-edge restore --workspace ./repo --alias repo --session "$SESSION" --mutation "$CHECKPOINT_ID"` and the displayed approval digest. Cloud clone creates a new cloud session directory. A local repository remains attached to its registered device.

## Fleet and action inbox

Read `GET /v1/agent-api/mission-control` or open its `/stream` endpoint. Each page includes pending interactions, active runs and recent runs, with plan progress, swarm status, available Hands placement, token usage/quota and cumulative checkpoint changes. Repeated edits to a path in separate steps contribute to multiple change counts. A user can act on an exact run and interaction directly from the workbench. Business callers see the permitted app, actor, Agents and rooms. Personal timeline mutations require the native owner.

Each SSE connection watches one authorized page, up to 24 runs. Follow `next_page` for further results. The gateway samples the current projection every second and sends a replacement snapshot on change. Reconnect with `Last-Event-ID`. A matching digest waits for changes. A stale digest receives `mission.reset` with the current page. Detailed per-run events remain available in the neutral session journal. The fleet digest, session revision, session event sequence and BFF view cursor are distinct.

## Deployment and verification

Apply PostgreSQL migration 0010 following the Edge migration. Use PostgreSQL for the durable run fleet and replicated Mission Control. The composed memory store supports development. Disable writers and back up the database before rollback. The timeline down migration rejects a database containing dependent branch, checkpoint or operation records.

Run `go test -race ./...` with the integration databases configured. The lineage tests exercise multiple generations, sparse divergent history and uncopied source rows. Cloud tests verify independent cloned directories and restore a safety checkpoint. The paired-device tests exercise local proof, binding and receipt validation. The Mission Control process test runs against split services with PostgreSQL and Valkey. [Mission Control acceptance test](../../deploy/tests/phase16_mission.py) · [Agent API](../../api/openapi/v1/agent-api.yaml) · [Browser BFF](../../api/openapi/v1/bff.yaml)
