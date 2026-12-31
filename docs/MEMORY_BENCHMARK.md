# LampOS memory retrieval checks

A project can keep the same name while its facts and supporting sources
change. The first check measures which facts reach a model. The second
checks which source the model can cite for an authorized fact.

## A year of changing facts

[The fixed answer key](../gateway/memory_quality_cases_test.go) has 44
English, Chinese and mixed-language questions. It includes two people
called 老王, a project's production and staging regions, two owner
corrections, and unrelated facts from another Agent, user and tenant.
Thirteen questions have no valid answer. Ten specify an interval in the
answer key. Six follow deletion of one historical version and a separate
live fact with a graph edge and itinerary.

The [network fixture](../gateway/memory_quality_fixture_test.go) runs
separate Gateway and Runtime HTTP servers, signed internal requests, a
durable worker and PostgreSQL. Fourteen independent task sessions call
`save_memory`. The owner corrects the first production region twice in
Memory Studio. The [corpus loader](../gateway/memory_quality_corpus_test.go)
dates those 16 assertions from January through December 2025 and supplies
three graph edges and their aliases. It leaves canonical messages and
their timestamps intact. The evidence tests compare the hour ending
just before the first event with the microsecond starting at that event.

[The scorer](../gateway/memory_quality_test.go) reads two requests sent
through the OpenAI Chat adapter to a local HTTP endpoint. **Automatic**
scores the saved facts in the initial system messages for the original
question. **Tool** scores the subsequent `search_memory` result given
the fixed topic, history flag and exact interval. The endpoint selects
the scripted tool and acknowledges the result. It never receives an
answer key. The scores measure retrieval and projection. They do not
measure a model's ability to choose tools, extract entities, interpret
dates for the tool or answer the question.

### Scoring

Exact requires the complete answer set without extras or duplicates.
Top-1 and hit@4 count questions with a relevant first result or a
relevant result in the first four, respectively. Their denominator is
the 31 answerable questions. Irrelevant rows include duplicate
assertions. A false positive is any result on an unanswerable question.
The time and graph rows below use exact answer sets.

| Measure | Automatic before | Automatic now | Tool before | Tool now |
| --- | ---: | ---: | ---: | ---: |
| Exact answer set | 19/44 | 31/44 | 31/44 | 41/44 |
| Top-1 | 16/31 | 26/31 | 22/31 | 29/31 |
| Hit@4 | 22/31 | 26/31 | 29/31 | 29/31 |
| Irrelevant rows | 56/80 | 19/47 | 29/66 | 4/41 |
| False positives | 4/13 | 1/13 | 1/13 | 1/13 |
| Time interval | 0/10 | 8/10 | 7/10 | 10/10 |
| Graph and name ambiguity | 3/7 | 4/7 | 4/7 | 7/7 |

The run covers 56 distinct sessions. Forbidden facts appeared in **0/44**
questions and deleted facts resurfaced in **0/6**. Two questions return
to sessions that previously saw the deleted facts. The test searches both complete
request bodies for forbidden fact text, IDs and the retired citation.
It also checks conditional correction retries, rejected stale edits,
cross-owner deletes and archive access. Separate calls to the public
`prewarm` endpoint verify a real rank hit, a dated query that must bypass
active ranks and a draft invalidated by deletion. These probes use the
runtime's local cache and do not count as extra questions.

### Editing an unsent question

The [edited draft check](../gateway/memory_edited_draft_test.go) saves two
appointments in separate sessions. A user types a question about Valencia
and changes just the city to Seville before submitting. With the old
overlap rule the first model request received July 12 in Valencia. A fresh
search returned July 15 in Seville. The check compares the submitted
question with a cold search, then repeats it unchanged to verify reuse.
This check is separate from the 44 questions above.

### Where the reader still misses

The lexical and graph reader has no embedding or reranking model in this
run. Both paths miss a Chinese paraphrase of a Kubernetes guide and an
English question about a food allergy saved in Chinese. Both return
related project or budget facts for a missing marketing budget.
Automatic projection can still include people who share an alias and
facts from another project. It cannot infer the exact evidence timestamp
of “the first time” or precise boundaries for “late March to early
April”. The explicit tool receives those boundaries from the fixture.
The automatic interval score includes six correct positive sets and
two correct empty sets. One empty set came from withholding recall on
an unresolved question about evidence before the first message.
The scores describe this synthetic corpus only.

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
go test -race -count=1 -timeout=20m -v ./gateway \
  -run '^TestMemoryQualityAcrossSessions$'
go test -race -count=1 -v ./gateway ./harness/memory ./app \
  -run '^(TestMemoryCitationAcrossMonths|TestCitationUsesOnlyVisibleEvidence|TestMemoryCorrection|TestMemoryCorrectionOwnerOnly|TestMemoryStudioAgentFilterBeforeLimit|TestMemoryStudioForgetClosesEvidence|TestStudioAndDiscoveryProxyRoutes)$'
```

Check that `TestMemoryQualityAcrossSessions`, `TestMemoryCitationAcrossMonths`
and `TestMemoryCorrection/postgres` ran. A skipped database test supplies
no score.

To check whether the memory shown beside an answer reached the model,
run the tracing tests with the same disposable database.

```sh
go test -race -count=1 -v ./gateway ./harness/engine ./harness/store/memstore ./app \
  -run '^(TestMemoryUses.*|TestStudioAndDiscoveryProxyRoutes)$'
```

`TestMemoryUsesSignedHTTP` compares each link with the actual final HTTP
request and the authorized conversation event. It distinguishes automatic
recall, explicit search, both paths and neither. It checks draft recall,
other principals, a disabled Agent, archival, rewind, correction and
forgetting. The model always replies `Checked.`, so answer wording
cannot identify the fact. The other tests cover clipped or copied input
and the bounds on recent results. This check measures input attribution
separately from retrieval quality.

To reproduce the year-long comparison, run the same four test files
against the parent of the commit that introduced the question set.
Both sides used PostgreSQL 17.12, pgvector 0.8.7 and Go 1.24.13 under
the race detector. The older reader prints its counters and fails the
new retrieval and dated-draft assertions. Run in a full checkout with
the disposable database URL exported.

```sh
change=$(git log --diff-filter=A -1 --format=%H -- gateway/memory_quality_cases_test.go)
before=$(mktemp -d)
git archive "${change}^" | tar -x -C "$before"
git archive "$change" -- 'gateway/memory_quality*_test.go' | tar -x -C "$before"
(cd "$before" && go test -race -count=1 -timeout=20m -v ./gateway \
  -run '^TestMemoryQualityAcrossSessions$')
```

For the six-month comparison, copy only
`gateway/memory_citation_benchmark_test.go` into a clean checkout of
the cited baseline and run `TestMemoryCitationAcrossMonths`. The older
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
