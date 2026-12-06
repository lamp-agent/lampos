# 0008. Content-addressed skills and one personal computer per owner

## Skill distribution

When a registry loads a skill, it packages the manifest and declared resources into a sorted tar.gz with fixed timestamps and modes. Manifest and UTF-8 script line endings are normalized to LF. References keep their original bytes. SHA-256 covers the compressed bytes, including the registered name. The publisher writes the archive under `skills/bundles/<hex>.tar.gz` before exposing the registry revision. Local development watches the skill directory and keeps the previous valid revision when publication fails. Embedded development can share a memory store. Separate local processes can use the same host directory via `LAMP_SKILL_BUNDLE_DIR`. Replicated deployments configure the runtime publisher and computer nodes against the same private S3 bucket.

The runtime selects the digest, script and lane from the authorized registry and journals the selected version for durable execution. Requests carry the digest, declared relative path, arguments, input and trusted session context. Nodes verify bytes on admission to their bounded disk LRU. Concurrent requests for a missing digest share one fetch. A live reader retains its archive during eviction. Workers and personal computers both use this path.

Guestd probes its installed marker before receiving archive bytes. A miss streams into private staging. Guestd verifies the digest, name, archive members and limits before atomically publishing the directory. Official files under `/opt/lamp/skills/<hex>/` belong to root and execute read-only as the guest user. Docker and Firecracker keep them on a separate 64 MiB tmpfs. Delivery can be repeated after a cold restore. Local marker latency and end-to-end RPC latency are separate measurements.

## Ownership and discovery

Tenant and subject identify the personal computer. A subject string can recur in two tenants. Each owner's fixed Dot and all its tasks address the same logical sandbox, while a replacement carrier gets a new generation. Gateway authenticates the human. Computerd checks the service credential, delegated owner and session, and the active run fence for agent calls. Node and guest credentials bind the instance generation.

| Path under `/home/lamp/workspace` | Purpose |
| --- | --- |
| `shared/` | Files explicitly shared across sessions |
| `env/` | Persistent user toolchains and virtual environments |
| `browser-profile/` | Chromium profile, including cookies and origin storage |
| `sessions/<id>/` | Default current directory for the authenticated session |
| `sessions/index.json` | Discoverable session IDs, kinds, titles and update timestamps |

Commands receive `LAMP_WORKSPACE_ROOT`, `LAMP_SHARED_DIR`, `LAMP_SESSION_ID` and `LAMP_SESSION_DIR`. Two tasks may both write a relative `result.json`. Each resolves to its own directory. An authorized session can read a sibling's file by its explicit path. Session directories organize one owner's data and share the same operating-system user. Guestd maintains the index from private metadata. Browsing uses a separate page target for each session within the owner's common Chromium profile.

## Lifetimes and deletion

Apply PostgreSQL migrations through 0004, before rolling out the controller and runtime. They persist completed reset keys, record a run's need for a personal computer across handoff, and journal carrier eviction. Guest commands and browser operations require the authenticated session ID and current Agent revision. A cold restore reloads the protected session index and the shared browser profile.

A durable worker records its need for a computer before the first personal operation and acquires a reference. That reference spans subsequent tool and model steps of the same claim. A replacement worker reacquires it before resuming inference, even if the next step uses no tools. Renewals carry the owner, session, run and lease epoch. Completion or handoff releases that epoch. A dead runtime's reference expires after 90 seconds. Active guest operations and connected desktop viewers also hold references. The controller derives the count from live references across replicas. A pure text turn consumes no personal compute.

After the last reference ends, idle time starts again. By default ten minutes of inactivity permits WARM and sixty minutes permits COLD. The controller verifies the portable snapshot, destroys the carrier and releases capacity. A later request from any session restores the workspace into a new generation. Docker pause can retain RAM during WARM. COLD releases the compute reservation.

`DELETE /v1/sessions/{id}` archives only an owned task and preserves its directory and canonical history. The optional `purge_workspace=true` removes its directory and index entry. Archive authorization closes admission for new work first. Retrying an interrupted purge rechecks ownership of the archived task. Other sessions can continue using the computer.

`POST /v1/computer/reset` is an explicitly authenticated user operation. An active reference produces HTTP 409. After references close, reset destroys the running carrier, retires its archive generation and erases its snapshots. The next use creates a clean workspace. Use the same `Idempotency-Key` when retrying, including after a lost response. A late retry of a completed reset must preserve files created in a newer generation. Canonical chat history stays in the session store. A reset covers sandbox storage, including the shared browser profile.

The archive service needs permission to list object versions and delete individual versions, including delete markers, under the owner's archive prefix. A retention policy or denied deletion leaves the reset incomplete and retryable. Skill objects live under a separate prefix and remain available to other users.
