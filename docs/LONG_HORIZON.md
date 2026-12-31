# Evidence across compaction and worker takeover

A long task may finish every planned step and still lose the first measurement it needs to cite. This exercise checks the answer saved in session history against the original records. It also checks the order of the reads and the actual number of write effects after a worker change.

For a separate test of evidence passing between Agents, see [single Agent and swarm comparison](SWARM_COMPARISON.md).

## Run the comparison

Run this command from the repository root with Go 1.24 or later.

```sh
go test -race -count=1 -v -run '^TestLongHorizon$' ./internal/evalhost
```

The default uses a fresh in-memory repository per run and a temporary directory for the independent write ledger. No network or model credentials are required. Set `LAMP_HORIZON_SEED` to a decimal unsigned integer to vary the readings, sources and requested records. Both arms use the same generated data.

For a database-backed run, set `LAMP_TEST_POSTGRES_DSN` to a **dedicated evaluation database** on PostgreSQL 17 with the `vector` extension installed in `public`. Run the same command. The test creates and drops an isolated schema per arm, using independent connection pools for the two workers.

## What changes between arms

Each trial takes 20, 50 or 100 model steps with a 2,048-token input budget. The original arm uses `HarnessProfile.RecentOnlyCompaction`. The default arm can keep receipts for identifiers explicitly named in the owner's opening request. Both pass through the same compaction, authorization and tool dispatch paths.

* The first worker reads numbered pages with random measurements. Two of the first five pages are requested. Similar but distinct identifiers appear near the end.
* Halfway through, the worker records progress once. The test expires its lease **after** the write and tool receipt commit. Another worker claims the run at a higher epoch. Stale journal and provenance updates must be rejected.
* A fresh adapter continues from the visible tool cursor. Its last response lists only complete records it can recover from the current request. It has no access to the seed, catalog or original history.
* The grader checks exact reference, page, reading and source ID. The file ledger must contain exactly one effect with the correct operation ID and value. A repeated or missing page read also fails the test.
* The control repeats each trial with page numbers in the request instead of identifiers.

### Fixed-seed observations

Seed `64461`, scripted reader. Each cell in the middle columns counts correctly cited records out of two.

| Model steps | Named, recency only | Named, default | Page numbers, both arms | Peak input estimate for named trials, both arms | Progress writes per trial |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 20 | 0/2 | 2/2 | 0/2 | 1,927 | 1 |
| 50 | 0/2 | 2/2 | 0/2 | 1,927 | 1 |
| 100 | 0/2 | 2/2 | 0/2 | 1,928 | 1 |

The estimate covers message content, tool calls and schemas at the provider boundary. The scripted reader exercises evidence availability. It does not measure model quality, billed usage or arbitrary reasoning over long tasks. The page-number control shows a remaining limitation for questions without explicit identifiers.

## What the runtime retains

The [selector](../harness/compaction/references.go) operates on the [current authorized projection](../harness/engine/projection.go). It reads no extra history and stores no new data. The owner must name a case-sensitive identifier of 3–64 letters, digits, underscores, hyphens or periods with at least one ASCII letter and one digit. Up to eight are considered. A match requires a whole quoted value in an already projected result. The current profile must still grant that tool. A newer matching result supersedes an older one.

The selector keeps at most three receipts within 60% of the original checkpoint length and at most 2,048 characters total for these entries. Receipts up to 768 bytes can be kept verbatim. For larger results only an existing host-generated artifact reference is eligible. The remaining space carries recent activity. The [compactor](../harness/compaction/turn.go) keeps the original source labels, external-content boundary, user steering and input ceiling. No new tool grant, model call or private reasoning storage is involved.

## Optional live reader

`TestLiveSurveyReader` uses the same scripted actions and recovery, then asks an OpenAI-compatible model to read the final projected request. Configure the [model endpoint](BENCHMARKS.md#run-with-your-own-model) and explicitly enable both switches. This schedules six final-answer requests before provider retries. A metered endpoint can incur charges.

```sh
LAMP_RUN_LIVE_SOTA_BENCH=1 LAMP_RUN_LIVE_HORIZON=1 \
  go test -timeout 20m -count=1 -v -run '^TestLiveSurveyReader$' ./internal/evalhost
```

The live reader cannot perform tool actions. Its answers are graded against the same private record set. Keep live results separate from the scripted measurements above.
