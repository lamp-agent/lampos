# 0010. Agent blueprints, sessions and specialist handoff

## Decision

An Agent has a stable identifier and **one current blueprint**. Publishing atomically replaces its execution policy and advances its revision. The registry retains one policy row per Agent. A session stores the Agent ID. Its next execution resolves the current prompt, tools, skills and memory policy, even when the conversation began under an earlier revision. Completed events and idempotent operation receipts retain their observed outcomes. Repeating an already completed operation does not run the model or its tools again.

A deployment publishes a trusted SYSTEM blueprint with a positive revision, defaulting to 1. A fresh installation can start at any declared revision. Each registry atomically applies newer releases across the supplied catalog, verifies identical content on same-revision retries, and ignores older releases during rolling restarts. Competing publications of different policies at the same revision produce a conflict. User bindings and session IDs remain stable as their next execution resolves the new policy.

The gateway exposes the current revision as an ETag. Agent Studio uses `If-Match` when publishing. An out-of-date editor receives HTTP 412 and must reload. The install API accepts an optional `expected_version` precondition. The binding holds the user's persona and companion primary session. There is no historical version picker or per-user version pin.

The owner Dot remains the tenant/user anchor. A user can install several companion Agents. Each has a unique primary session. A specialist can have several concurrent task sessions. The user is bound to `dot-default` during bootstrap, and `POST /v1/dot/messages` addresses that Agent's primary. It uses the same registry and execution rules as every other Agent.

| Official Agent | Session type | Capabilities selected by its blueprint |
| --- | --- | --- |
| `dot-default` | Companion | Short conversational window, web and memory tools, voice/video, specialist handoff |
| `deep-researcher` | Task specialist | Research, report skill, Code Mode, ephemeral execution |
| `computer-operator` | Task specialist | Personal desktop, terminal, browser and workspace automation |

SYSTEM blueprints are owned by the platform. PRIVATE blueprints are visible to their owner. PUBLIC blueprints are discoverable by other users of the same tenant. Publishing a user blueprint requires ownership. Creating one also installs it for its creator. Configured tool backends determine which capabilities can run. Web search uses the deployment's ordered provider list. The web fetch tool reads bounded public HTTP(S) text. [Web search and fetch decisions](0009-pluggable-web-search-and-ssrf-safe-fetch.md)

## Execution and revocation

The runtime assembles a specification from the current blueprint, binding and request. Operator ceilings and explicit request restrictions apply to the resulting tools, sandbox access, model roles and limits. The stable prompt prefix belongs to the Agent's current revision. User persona, relevant memory and session history enter the dynamic portion. Each mounted skill names an exact SHA-256 archive. Publishing can change a mount without changing the user's session ID.

Discovery, direct invocation, Code Mode, skill scripts and stream tools check the same grant. The runtime rechecks the current revision before executing a saved tool proposal. A worker cannot perform a new effect with an obsolete Agent passport. Capabilities revoked between the model turn and dispatch fail closed. Starting a fresh run in the same conversation resolves the updated blueprint. Commands already accepted by a guest have their own execution lifecycle.

For a skill script, the runtime signs the skill name, archive digest and execution lane into the grant. Hands checks all three before fetching the archive or attaching to a job. The request names a script under the verified archive's `scripts/` directory. Its extension selects the interpreter. The caller can supply arguments and JSON input.

For `spawn_subagent`, the source must permit the target Agent, the target must be an installed specialist and the parent event must be canonical. The child carries the source session and event, target Agent and attenuated limits. Its credentials bind tenant, user, Dot, session, Agent ID, revision, run and lease epoch. Personal-computer access requires the target's own grant. Handoff does not give the caller the specialist's tools. Cross-Agent delegation retains explicit restrictions from the parent request.

One owner still has one logical computer. Guest actions carry trusted session and Agent identity. `agents/<agent_id>/` and `LAMP_AGENT_ID` identify the Agent's workspace namespace. `sessions/<session_id>/` remains the default working directory. Like the shared browser profile, these directories are part of the same user's disk. A restricted Agent must be denied the personal lane before reaching the guest.

## Memory and evaluation

`USER_GLOBAL` facts belong to the user. An `AGENT_SCOPED` fact includes the Agent ID. `GLOBAL_AND_AGENT` reads both the owner's global facts and that Agent's facts. `AGENT_ONLY` reads and writes only the second set. `NONE` disables memory tools and automatic fact injection. A new fact defaults to Agent scope. Evaluations isolate trial owners and report the Agent ID and measured revision. An explicit `--agent-version` asserts the current revision when the evaluation starts. Individual trials share the configuration captured for that evaluation.

## Deployment and API

PostgreSQL resolves the user by the authenticated tenant digest and exact user subject. A new identity receives an independently allocated database ID.

Apply PostgreSQL migration 0005 before starting the new services. Seed creation is idempotent. Use the same writable authority for the control-plane registry and session store across replicas. The Agent Hub supports the catalog, installation, current configuration, publication and conversations. The durable message endpoint uses PostgreSQL or the in-process development store. The OpenAPI contract documents the bodies and responses. [Gateway API](../../api/openapi/v1/gateway.yaml)
