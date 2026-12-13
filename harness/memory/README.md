# LampOS memory retrieval

Memory Studio deletion and historical correction have different lifetimes.
Migration 0031 adds a terminal `forgotten_at` mark. The owner mutation closes
merged copies and attached edges in the same transaction. A graph-only edge
with the same normalized text is closed within its original scope. Ordinary
corrections retain their lineage for an explicit historical read.

The reader filters forgotten facts before scoring and graph expansion. It also
excludes episodic digests covering their source ranges. Shared graph endpoints
retain independent edges. A deletion suppresses their previous summaries and
aliases until the owner supplies fresh evidence. Owner generation
changes invalidate draft ranks and prior tool receipts. The weaver verifies
the forget generation under the owner lock before persisting and applying a
plan. New summaries omit memory tool arguments and results.

Deletion prevents recall of an item and its tracked derivatives. Canonical
conversation events, prior generated summaries, separately maintained profile
blocks, backups and independent statements follow their own retention rules.
Use the owner erasure process for account-wide removal. A schema downgrade
that would re-expose forgotten items fails closed.

## Time ranges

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

Run the following against a disposable PostgreSQL database with pgvector
installed in `public` and `LAMP_TEST_POSTGRES_DSN` set.

```sh
go test -race -count=1 ./harness/memory
go test -race -count=1 -run 'Memory|Compaction' ./gateway ./harness/engine ./harness/store
```
