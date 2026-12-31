# LampOS memory retrieval

Memory Studio deletion and historical correction have different lifetimes.
Migration 0031 adds a terminal `forgotten_at` mark. The owner mutation closes
merged copies and attached edges in the same transaction. A graph-only edge
with the same normalized text is closed within its original scope. Ordinary
corrections retain their lineage for an explicit historical read.

The reader filters forgotten facts before scoring and graph expansion. It drops
an episodic digest if it overlaps the source range of a superseded or forgotten
fact or repeats its text after case and spacing normalization. Shared graph endpoints
retain independent edges. A deletion suppresses their previous summaries and
aliases until the owner supplies fresh evidence. Owner generation
changes invalidate draft ranks and prior tool receipts. The weaver verifies
the forget generation under the owner lock before persisting and applying a
plan. Owner corrections invalidate pending proposals as well. On retry the
weaver skips the retired source ranges, merged observations and earlier
copies of the corrected text. A fresh owner statement after the change
can establish the value again. New summaries omit memory tool arguments and
results.

Deletion prevents recall of an item and its tracked derivatives. Canonical
conversation events, prior generated summaries, separately maintained profile
blocks, backups and independent statements follow their own retention rules.
Use the owner erasure process for account-wide removal. A schema downgrade
that would re-expose forgotten items fails closed.

## Correct a fact

In Memory Studio, choose **Correct** on a current fact. The new version
starts when the old one ends and keeps the same scope, Agent, kind and
salience. Its evidence starts empty. Earlier conversation references and
attachments stay on their original versions. Matching active copies in
that scope close under the same consolidation rule described below.

Enable **Include superseded memories** to see earlier versions. **View
previous version** and **View replacement** move between corrected facts
in the same result set. **Forget
version** removes that version, its sources and its consolidated copies
from recall and history. The current fact remains available. Deleting the
current fact also preserves independently corrected earlier versions.

An authenticated personal client reads `id` and `revision` from
`GET /v1/agent-api/memory/items`, then submits the new text to
`POST /v1/agent-api/memory/items/{memory_id}/correct`.

```json
{
  "expected_revision": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
  "fact": "The new meeting day is Thursday."
}
```

Use the revision returned by the server. A successful response includes the
new ID and revision. An identical retry returns that same version while it
remains active. On HTTP 409, read the latest version before editing again.
`DELETE /v1/agent-api/memory/items/{memory_id}?history=true` requires the
exact ID of a previous owner-corrected version. Omitting `history` targets
an active ID. Each request operates on a single version and its duplicates.

## Trace a fact to a reply

In Memory Studio, open **Conversation evidence** on a saved fact and choose
**View source** to revisit the message it came from. Manual entries can
have no conversation source. **Recent answers** shows when an Agent
received this version through automatic recall, a memory search or both.
**View answer** jumps to the exact reply. The model may have ignored a
fact it received. Correct or delete the version on the same card.

Personal clients can use
`GET /v1/agent-api/memory/items/{memory_id}/uses`. Each item includes
`session_id`, `run_id`, `agent_id`, `answer_seq`, `answered_at` and `via`.
Fetch the conversation separately with the owner's current access.
Use `?history=true` with the earlier ID to inspect a superseded fact.
Correction does not transfer prior use to a new version. Forgetting hides
the version and its links, while the original chat stays in its session.

This view checks up to 128 recently completed user turns and shows the ten
most recent accessible matches. It covers personal text replies committed
after tracking was enabled. Archived tasks, answers outside the active
branch, revoked Agent access, calls, scheduled runs and business chats
are excluded. There is no inference from matching words in older chats.

Each committed final answer can reference up to 64 distinct fact versions.
The private receipt stores IDs, content revisions and delivery paths. A
fact qualifies only when its complete, authorized note or verified search
result survives final context trimming. Draft ranks, earlier model steps,
clipped rows and expired tool results supply no references.

Public conversation history keeps memory tool names and call IDs while
hiding arguments and inline results. Code Mode script arguments are
private, and successful nested memory calls also mark the script's
result private. These controls leave the owner's messages, the assistant's
replies and the original internal execution records intact.

## Consolidation

Studio and scheduled maintenance retain the fact with the latest valid start
time in each owner, scope, Agent and memory kind. Ties use creation time and
then ID. Matching ignores case, extra spaces and a final English or Chinese
period. Future facts wait until their validity begins.

Live evidence anchors and active graph links follow the retained fact. It
inherits a source range if it lacks one. Each superseded copy keeps its own
source range in history. Forgetting the retained fact closes its merged copies
and their citations in the same transaction.

## Evidence anchors

Use `POST /v1/memory/evidence` to attach a source to an active memory. Supply
`memory_id`, `modality`, `artifact_uri` and the 64 hexadecimal digits of
`content_sha256`. The service records the owner's digest and source reference
without downloading the file. Use an `artifact://` reference or a stable
`https://` URL free of credentials, query parameters and fragments.

| Modality | Location |
| --- | --- |
| `document_page` | `page_number` starts at 1. Use `quote_excerpt` for a passage. |
| `image_region` | `bbox_json` holds normalized left, top, width and height. The region must fit inside the image. |
| `audio_video_span` | `start_ms` starts at zero or later. `end_ms` must be greater. |
| `artifact_chunk` | The URI and digest identify the chunk. |

`GET /v1/memory/{memory_id}/evidence` and
`GET /v1/memory/evidence?memory_id=...` return live sources for the
authenticated owner, newest first. When you know the source but have forgotten
the wording, search **Source title** in Studio or pass `source_title` to
`GET /v1/agent-api/memory/items`. This case-insensitive substring filter
combines with the text, Agent, time and history filters. It searches live
titles only. Business apps cannot use this filter or owner corrections.

For each fact already retrieved, recall chooses a citation from the 16 newest
live references. It uses the visible title and location, with hints such as
`page 8`, `第8页`, `screenshot` or `录音 0:02.125`. A requested time includes
the start of a clip and excludes its end. When the requested page or time is
missing, recall omits the citation. Ties favor the newest reference. Quotes,
file contents and source URLs stay out of both ranking and citation text.
See the [six-month retrieval check](../../docs/MEMORY_BENCHMARK.md).

## Time ranges

### Direct questions

For a personal text turn on PostgreSQL, a direct question such as “Where was
the office in April 2025?” or “2025年4月仓库在哪里？” can select past records
before the first model call. An absolute month or day uses UTC unless you
specify an IANA zone. For a relative period, include the zone in the
question, as in “上周二提到的地址是什么 Asia/Shanghai？”.

Automatic lookup accepts one completed day, week or month. It uses the
original run timestamp, including after takeover. A question about when
something was saved uses recording time. A question about what was said
uses conversation evidence time. Other dated questions use validity time.
The model receives the interval and at most four historical facts. A
recognized but unresolved period leaves automatic recall empty so the
model can ask for a date or use the explicit tool.

Only the original question from the signed-in owner can select this
path. Draft ranks, today's profile, undated episodes and past procedures
stay out of that historical projection. Archived sessions cannot read
memory. Forgetting still excludes the selected fact from every date.

### Explicit search

The `search_memory` and `memory_search` tools accept either `relative_range`
or `time_range`. Sending both fails validation. Keep the topic in `query`.
For “上周二决定了什么？” the model can use the owner's stated time zone and
leave date arithmetic to the runtime.

```json
{
  "query": "决定",
  "include_superseded_history": true,
  "relative_range": {
    "axis": "evidence",
    "period": "上周二",
    "timezone": "Asia/Shanghai"
  }
}
```

| Calendar period | Examples |
| --- | --- |
| Local day | `today`, `yesterday`, `今天`, `昨天` |
| Monday through Sunday | `this week`, `last week`, `本周`, `上周` |
| Day of this or the previous week | `this Monday`, `last Tuesday`, `本周一`, `上周二` |

Both `last Tuesday` and `上周二` mean Tuesday in the previous calendar
week. Specify an IANA zone such as `America/New_York` or `UTC`. The tool
rejects unknown names, `Local`, ambiguous abbreviations, skipped dates and
unsupported phrases. Each boundary uses its own UTC offset so a local day
can span 23 or 25 hours. Durable runs use the original admission timestamp
across retries and worker changes. A live call uses the tool invocation
time. The first match includes the resolved `time_range`.

For explicit dates, supply RFC 3339 boundaries with offsets. A window starts
at `from`, excludes `until`, and spans at most 366 days.

```json
{
  "query": "launch decision",
  "include_superseded_history": true,
  "time_range": {
    "axis": "evidence",
    "from": "2026-12-01T00:00:00+08:00",
    "until": "2026-12-02T00:00:00+08:00"
  }
}
```

| Axis | Matching criterion |
| --- | --- |
| `evidence` | Timestamp of a session event in the recorded evidence range. Requires linked evidence in PostgreSQL. |
| `valid` | Overlap with the fact or edge's validity interval. |
| `recorded` | Time the memory or edge entered the store. |

Historical lookup requires explicit opt-in even with a time range. The
ephemeral fixture has no durable event timestamps, so evidence-time queries
there produce no matches. A `save_memory` call from a committed text turn
links its original owner statement. The store rechecks the event's provenance
and active lineage before writing that link. Direct Studio entries and
unsynced calls have no evidence timestamp.

## Entity recall

The weaver can record up to 16 aliases cited in the owner's statement.
An exact name or alias takes priority over weak semantic matches. With a
1536-dimensional embedding route, the weaver indexes entity names and types
when they are updated. Existing entities gain vectors on their next update.
The graph reader admits at most four semantic seeds below cosine distance
0.3, checks scope for both endpoints, then performs bounded two-hop ranking.
Vector proximity never changes entity identity.

## Hybrid ranking

The reader embeds the original utterance and extracts up to 16 distinct
Latin words plus CJK phrases, bigrams and trigrams for lexical matching.
It combines reciprocal ranks with full-precision cosine similarity, exact
span coverage, personalized PageRank and overlap with the requested
validity window. Ties use validity time and the memory ID.

To add a cross-encoder, merge a `memory.rerank` route into the provider
configuration. For example, a local server can use this configuration.

```yaml
providers:
  endpoints:
    local-rerank:
      protocol: rerank
      model: multilingual-reranker
      base_url: http://127.0.0.1:8082
      timeout: 2s
      max_concurrency: 4
  routes:
    memory.rerank: [local-rerank]
```

The adapter posts the query and up to 32 authorized candidate texts to
`/v1/rerank` after closing the read transaction. The endpoint returns
`results` with a zero-based `index` and `relevance_score` between 0 and 1
for each document. The reader retains the deterministic ranking when the
route is absent, unavailable or returns an invalid batch. Draft prewarming
uses local lexical matching only.

Run the following against a disposable PostgreSQL database with pgvector
installed in `public` and `LAMP_TEST_POSTGRES_DSN` set.

```sh
go test -race -count=1 ./harness/memory
go test -race -count=1 -run 'Memory|Compaction' ./gateway ./harness/engine ./harness/store
```
