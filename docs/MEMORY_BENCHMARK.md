# LampOS memory retrieval check

A project can keep the same name while its facts and supporting sources
change. This check asks two separate questions. Did recall return the
authorized version for the requested period? Did it cite the requested
source on that version?

## Six months of versioned evidence

[The fixed case set](../gateway/memory_citation_benchmark_test.go) covers
January through June 2025 in three two-month windows. The authenticated
Gateway creates each fact and attaches seven owner-supplied anchors. SQL
sets the historical boundaries and source order so the test never depends
on the host clock. Each call goes through the PostgreSQL runtime reader,
`memory.Postgres.HybridSearch`, with a half-open validity window and
explicit history. Same-phrase controls belong to another tenant and an
unrelated Agent.

Each window repeats eight English and Chinese queries. Six specify a
source, including two different pages of one manual, a recording, an
image region, a memo and a cost document. Two supply only the topic
and expect the newest live source. The test checks the exact item and
Dot, rejects additional rows, and compares the citation with the expected
evidence ID and location. A missing fact also counts as a citation miss.

| Measured result | Newest source only | Query-aware source |
| --- | ---: | ---: |
| Correct version and no extra rows | 24/24 | 24/24 |
| Requested source or location | 0/18 | 18/18 |
| No source hint | 6/6 | 6/6 |
| All citation decisions | 6/24 | 24/24 |

The first column was measured on `64a5657952873111722f77ef361a0482b8e63588`
with just the fixed test file added. The reader then always selected the
newest source. The test also reports that control directly from the fixture's
source order. Both runs used PostgreSQL 17 with pgvector and Go 1.24.13
under the race detector.

These are eight distinct synthetic queries over three periods. The question
already contains the topic. The check measures metadata selection given
owner-provided anchors. It involves no file download, OCR, audio transcription,
model generation or semantic judgment. Recall considers at most the 16 most
recent live anchors per retrieved fact. Studio's `source_title` filter can
also find older evidence by title.

## Run the checks

Use a disposable PostgreSQL 17 database with the `vector` extension in
`public`. Set `LAMP_TEST_POSTGRES_DSN` to its connection URL and grant the
test role permission to create schemas. The Gateway test creates, migrates
and removes its own schema. From the repository root, run

```sh
: "${LAMP_TEST_POSTGRES_DSN:?set the disposable PostgreSQL URL}"
go test -race -count=1 -v ./gateway ./harness/memory ./app \
  -run '^(TestMemoryCitationAcrossMonths|TestCitationUsesOnlyVisibleEvidence|TestMemoryCorrection|TestMemoryCorrectionOwnerOnly|TestMemoryStudioAgentFilterBeforeLimit|TestMemoryStudioForgetClosesEvidence|TestStudioAndDiscoveryProxyRoutes)$'
```

Check that `TestMemoryCitationAcrossMonths` and `TestMemoryCorrection/postgres`
ran. A skipped database test supplies no score. To compare against the
previous reader, copy only `gateway/memory_citation_benchmark_test.go` into
a clean checkout of the baseline and run the first test. The previous
reader fails the 18 source-specific assertions and prints the counters.

## Independent checks

- [Location selection](../harness/memory/citation_test.go) covers missing
  pages, the end of a clip, same-title pages, the candidate bound and
  metadata that must never influence citation choice.
- [Corrections](../gateway/memory_correction_test.go) exercise Gateway
  requests in local, split-runtime and PostgreSQL configurations. Two
  conflicting writes race on one revision. The suite checks the winning
  version, retry behavior, unchanged permissions, earlier sources,
  cross-tenant isolation and selective forgetting.
- The PostgreSQL case changes a fact while reranking is in progress. It
  checks stale draft ranks, graph-only edges, shared entity metadata,
  conversation evidence, vectors and episodic recall. A separate
  [forgetting check](../gateway/memory_forget_test.go) covers active IDs.
- The [weaver takeover case](../gateway/memory_correction_weave_test.go)
  corrects a fact after saving an extraction plan. A replacement worker
  must discard stale output, skip retired evidence, preserve the original
  conversation and accept a later owner statement.
- [The client suite](../sdk/test_contracts.py) runs both SDKs against a
  local `lampd`. The [browser check](../web/tests/memory-live-browser.cjs)
  adds two signed-in tabs, source filtering, version navigation, mobile
  layout and selective deletion. See the [workbench guide](../web/README.md)
  for its loopback setup.

See [memory retention and correction semantics](../harness/memory/README.md)
for the scope of a single version's deletion and the separate account
erasure process.
