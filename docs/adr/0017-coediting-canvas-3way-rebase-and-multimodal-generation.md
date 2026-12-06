# ADR 0017 — Co-editing canvases and generated media

## Decision

A canvas is a versioned resource inside an authorized conversation. Each successful edit records who changed it, its complete new content, the patch summary and the canonical event sequence. A generated image, narration or video is an immutable session artifact. Both resources have stable IDs that the Agent can reference and a business application can display.

## Editing a canvas

Grant `canvas_create`, `canvas_read` and `canvas_patch` in both the deployment profile and the Agent blueprint. Canvas tools run under a durable turn's current Agent grant and lease. Supported kinds are Markdown, code, HTML, Mermaid and SVG. A canvas holds up to 128 KiB and 2,048 lines. A patch contains at most 32 operations.

1. Open the canvas card beside the conversation. The drawer can display a selected revision, the differences between revisions, and supported previews. Select lines and submit an instruction to work on that passage.
2. The Agent API accepts `canvas_selection` on `POST /v1/agent-api/sessions/{id}/messages`. The selection identifies a canvas, an immutable base revision, one-based inclusive line numbers and the exact selected text. Runtime verifies the text against an authorized revision and appends nearby numbered lines to the model request. The static system and tool prefix retains its cache identity. Queue text edits retain the selection. Promoting a queued turn carries its selection to the active run and its replacement worker.
3. An Agent patch specifies the base revision and either a unique exact `old_str` and its replacement or a line range with replacement text. Operations refer to the same base and are submitted in document order. Runtime maps unchanged lines from the base to the current revision. An edit to line 2 can coexist with a patch to line 18 even if lines were added above it. Overlapping changes or ambiguous matches return a structured conflict with the current revision and nearby lines. The failed patch leaves the document unchanged.
4. For a human save, send the entire edited content to `PUT /v1/agent-api/canvases/{canvas_id}?session_id={session_id}` with a strong `If-Match` revision, for example `"3"`, or a matching `expected_revision` in the body. A stale precondition returns HTTP 409. Read history at `/canvases/{canvas_id}/revisions` with the same session. To restore an earlier revision, read its authorized snapshot and save that content against the current head. The restore becomes a new revision.

The store commits revision data, the canonical marker and the public change event together on PostgreSQL. Long model calls leave the database available to human saves. At commit, a worker can advance its expected sequence over a gap accounted for entirely by committed canvas revisions. This preserves the already computed model result and the canonical references in its checkpoint. Ordinary intervening conversation events, lease changes and timeline changes retain their normal conflict handling.

The PostgreSQL primary measures lease expiry using its own clock. A forward clock step longer than the remaining lease permits another worker to take over. If the original worker was still saving the model response, the replacement can repeat inference. Once the tool proposal is checkpointed, the replacement resumes tool dispatch. Canvas changes and video submissions use stable operation keys across workers. [Durable recovery boundaries](0005-ungraceful-crash-recovery.md)

Canvas reads resolve revisions through the session's active lineage intervals. Forks share earlier revisions, independent branch edits may produce gaps in the visible revision numbers, and a session rewind changes which revisions are visible. Restoring old content as a new edit leaves other resources at their current point. Rewinding the conversation selects the canvas revisions and conversation events visible at that earlier point. Business credentials also require the permitted Agent and acting participant for the room.

## Provider routes, quota and storage

Grant `generate_media` and bind the relevant logical roles. The provider layer owns network protocols and the external service owns inference and hardware. Use the offline media provider for local development or the provider-specific configuration in the production example. [Media adapter configuration](../../providers/mediagen/README.md)

| Role | Protocol | Result |
| --- | --- | --- |
| `media.image` | OpenAI-compatible image generations and multipart edits | A raster image with its actual media type and dimensions |
| `media.audio` | OpenAI-compatible speech | Downloadable audio, independent of live call playback |
| `media.video` | HTTP submission, status and content retrieval | A durable job followed by an MP4 artifact |

The tool accepts a prompt, modality and applicable generation options. It resolves reference artifact IDs under the caller's current session. Provider-returned bytes or an authorized download stream go through size-bounded ingestion and integrity checks before publishing an artifact receipt. A permitted external download origin receives no provider credentials. Provider access URLs do not enter model receipts or persisted UI cards.

Configure `app_daily_media_units`, `user_daily_media_units` and `max_run_media_units` under `quota`. Images, edits and audio each consume one unit. Video uses the requested duration in seconds. A stable operation ID prevents duplicate charges on replay. Redis-compatible Valkey enforces budgets across replicas, and the development ledger enforces them in memory.

## Asynchronous video and crash recovery

Use a direct `generate_media` tool call for video so the durable turn can suspend and resume. Code Mode can chain the synchronous image, edit and audio operations. Runtime checkpoints the dispatch intent and the selected provider route before submitting the video with its stable idempotency key. The adapter's deployment must support replay of a submission using that key. Once the provider accepts the job, Runtime stores its private handle, parks the run in `WAITING_REMOTE_JOB` and releases the worker and run lease. Queue capacity is available to the next turn, including when the provider takes minutes.

In a split deployment, enable `scheduler.media_runtime_url` in the scheduler configuration and provision its service signing identity. The scheduler uses a bounded polling loop and calls Runtime over authenticated RPC. Runtime claims a due job, rechecks the originating scope and current Agent policy, polls the pinned provider and stores a verified result. The tool receipt and the transition to `QUEUED` commit together. A replacement worker consumes the stored result before the next model call. The combined local server polls its own jobs. Polling is the completion transport in this release.

Transient polling errors back off. A job pending for 24 hours receives an error result. Cancellation invalidates outstanding claims. A late provider completion cannot revive the canceled run. The system deduplicates completed synchronous artifacts by their dispatch receipts. When an external effect's outcome is unknown, it follows the durable reconciliation policy.

## Presentation and deployment

An Agent may emit `<lamp-canvas id="…" revision="3" />` or `<lamp-media id="…" kind="video" />`. The BFF binds the tag to a slot, resolves it using the session and caller authority, and emits a view update addressed to that slot. Canvas access fetches the authorized revision and head. Media access obtains a short-lived URL on demand. The persisted view holds identifiers and validated metadata. Image, video and audio cards use their respective browser renderers.

Apply PostgreSQL migration 0011. Use PostgreSQL, Valkey and private S3-compatible storage for replicated interactive and async video workloads. The in-memory profile supports local testing. The public API, BFF schemas and four-process smoke test describe the client contracts and executable acceptance cases. [Agent API](../../api/openapi/v1/agent-api.yaml) · [BFF](../../api/openapi/v1/bff.yaml) · [Canvas and media smoke test](../../deploy/tests/phase17_canvas_media.py)
