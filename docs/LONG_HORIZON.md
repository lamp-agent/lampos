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

Each trial takes 20, 50 or 100 model steps with a 2,048-token input budget. The original arm uses `HarnessProfile.RecentOnlyCompaction`. The default arm can keep a few older receipts relevant to the owner's opening request. Both pass through the same compaction, authorization and tool dispatch paths.

* The first worker reads numbered pages with random measurements. Two of the first five pages are requested. Similar but distinct identifiers appear near the end.
* Halfway through, the worker records progress once. The test expires its lease **after** the write and tool receipt commit. Another worker claims the run at a higher epoch. Stale journal and provenance updates must be rejected.
* A fresh adapter continues from the visible tool cursor. Its last response lists only complete records it can recover from the current request. It has no access to the seed, catalog or original history.
* The grader checks exact reference, page, reading and source ID. The file ledger must contain exactly one effect with the correct operation ID and value. A repeated or missing page read also fails the test.
* Each pair runs with three forms of the same question. The owner supplies exact identifiers, a list of page numbers or a question containing quoted site names without specifying a tool field. The last variant includes similar place names on later pages.

### Fixed-seed observations

Seed `64461`, scripted reader. Each evidence cell shows correctly cited records out of two, **recency only → default**.

| Model steps | Exact identifiers | Page numbers | Quoted sites | Highest input estimate across arms | Progress writes per trial |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 20 | 0 → 2 | 0 → 2 | 0 → 2 | 2,048 | 1 |
| 50 | 0 → 2 | 0 → 2 | 0 → 2 | 2,048 | 1 |
| 100 | 0 → 2 | 0 → 2 | 0 → 2 | 1,937 | 1 |

The estimate covers message content, tool calls and schemas at the provider boundary. The scripted reader measures the availability of exact facts after compaction and recovery. It cannot measure model quality or billed usage. The harness performs the reads, write and recovery. The script fixes the tool sequence, including the point at which the run should return its answer.

## What the runtime retains

The [selector](../harness/compaction/references.go) operates on the [current authorized projection](../harness/engine/projection.go). It reads no extra history and stores no new data. The current profile must still grant the tool. It first looks for case-sensitive identifiers of 3–64 characters with at least one ASCII letter and one digit. These must match whole quoted values. A newer matching result supersedes an older one.

When no identifier is present, [query matching](../harness/compaction/locators.go) can use up to eight alternatives from the opening request.

* A short top-level list of unsigned integers such as `{"sections":[3,7]}` matches `"section":3` or `"section":7`. The field name uses a simple trailing `s` rule. A cursor, quantity or string with the same digits does not qualify.
* A quoted name such as “Cedar Grove” must match a complete JSON string value. “Cedar Grove West” cannot satisfy that request. Unquoted prose, semantic aliases and later changes to the question fall outside this matching rule.

The fallback requires one matching successful receipt per target. If two receipts mention the same name, the selector abstains for that name. It checks at most four JSON levels, 512 receipts and 256 KiB of projected results. An opening request or individual result over 8 KiB disables this fallback. Selection is recomputed when rebuilding the request after takeover. It never calls a tool again.

The selector keeps at most three receipts within 60% of the original checkpoint length and at most 2,048 characters total for these entries. Receipts up to 768 bytes can be kept verbatim. Larger results qualify only for an exact identifier and a host-generated artifact reference. The remaining space carries recent activity. The [compactor](../harness/compaction/turn.go) keeps the original source labels, external-content boundary, user steering and input ceiling. No new tool grant, model call or private reasoning storage is involved.

## Stop rereading the same artifact page

In an interactive personal run, three consecutive steps may return the same immutable page while `more` is true. The [runtime](../harness/engine/artifact_progress.go) checks for one `read_artifact` call per step, no accompanying text or images, matching page arguments, identical results and a usable `next_offset`. It checks at most four pairs of committed events and the pending proposal in the current run's loaded window. The next request gets one short reminder if the context budget and tail middleware allow it. The reminder contains no artifact data.

If the model still requests that page alone, the worker pauses before prefetch, execution and tool charges. The owner can approve one read, edit the arguments to advance the cursor or reject the call. Another unchanged request needs a fresh decision. An edit passes through the usual schema, current Agent grant, quota and artifact scope checks. Rejecting a read returns a rejection receipt to the model. The run still has its original step limit.

Steering, other tools, progress text, different results or a changed cursor break the sequence. This check excludes head, tail and grep, completed pages, calls already subject to tool approval, delegated work, business apps and background runs. It leaves polling and writes alone.

```sh
go test -race -count=1 -v -run '^Test(DurableArtifactProgress|ArtifactProgressScope)$' ./harness/engine
```

The [scripted reader](../harness/engine/artifact_progress_test.go) submits a run with seven model steps, requests four bytes per page and signals each read for speculative execution. A second worker takes over after the third read. The reader either follows `next_offset` from the visible receipt after a reminder or keeps requesting the first page. The table counts repository reads, including speculative reads. The two baseline rows use the same script against revision `ae6305a6`.

| Case | Model calls | Reads | Tool charges | Owner decisions | Result |
| --- | ---: | ---: | ---: | ---: | --- |
| Baseline | 7 | 7 | 7 | 0 | Step limit reached |
| Follow the reminder | 5 | 4 | 4 | 0 | Reached the last page |
| Owner advances the cursor | 5 | 4 | 4 | 1 | Reached the last page |
| Owner rejects the read | 5 | 3 | 3 | 1 | Reader stops |
| Owner approves once, then rejects | 6 | 4 | 4 | 2 | Reader stops |
| Baseline with three tool charges allowed | 4 | 4 | 3 | 0 | Quota reached after prefetch |
| Same cap, owner edits the paused read | 4 | 3 | 3 | 1 | Quota prevents the read |

The test also revokes the tool while the worker waits and submits a reference from another tenant. Neither case delivers a fourth page to the model. These trials measure execution and accounting with an in-memory store. The script fixes the response to the reminder, so they cannot predict how frequently a model will correct its own cursor.

## Repair an unsupported plan claim

A delivery plan can require a particular tool to produce an artifact. A successful delivery call and an unrelated source report from the same batch do not satisfy that condition. The [verifier](../harness/plan/verifier.go) checks both requirements on one committed receipt. Items requiring only a tool or only an artifact are still checked independently. The plan declares tool names, so identical requirements on multiple items may share a receipt. The check cannot determine whether an artifact contains the correct business data.

The runtime associates results with proposals by batch and call ID. A host offload or generated-media output carries its own receipt. An inline `artifact_uri` also needs a successful registration through the configured artifact repository during that operation, under the same owner and session. The repository tracks up to 16 distinct registrations per invocation. Older events without the host marker cannot establish artifact production. A plan receipt grants no access to object bytes.

```sh
go test -race -count=1 -v -run '^TestPlan(ReceiptBatchCorrelation|RepairAcrossTakeover)$' ./harness/engine
```

The [delivery trial](../harness/engine/plan_repair_test.go) uses the real runtime with a scripted model and a local delivery ledger. Valid inline and offloaded outputs verify in three model steps. When the output is absent or belongs to the source reader, a replacement worker receives one verification reminder. The script uses `plan_update` to mark only the delivery item blocked and explain why. The final report is `PARTIAL` after five model steps. All four cases require one source read, one approval and one delivery write. The runtime checks evidence and limits reminders. The model decides how to revise the plan.

## Optional local reader

Use a local OpenAI-compatible Chat Completions server at a literal loopback IP. This test sends no credentials and uses no proxy or redirects. To start with two requests, select the paired 20-step site question.

```sh
LAMP_RUN_LOCAL_HORIZON=1 LAMP_LOCAL_HORIZON_MODEL=my-local-model \
  LAMP_LOCAL_HORIZON_URL=http://127.0.0.1:11434/v1 \
  go test -count=1 -v -timeout 20m -run '^TestLocalSurveyReader$/^site-20$' ./internal/evalhost
```

Use `-run '^TestLocalSurveyReader$'` for all 18 requests. Each final answer streams through the provider adapter using the actual projected messages with tool definitions removed. The reader cannot call tools. The grader checks the committed reply for exact fields, missing sources, incorrect citations and invalid JSON. An invalid control answer is recorded separately. The default arm must return both exact records.

The local survey and [dispatch comparison](SWARM_COMPARISON.md) each allow one concurrent request, 75 seconds to the first generated token and 90 seconds for the whole request. Set `LAMP_LOCAL_TRIAL_REASONING_EFFORT` only for a local server that accepts the Chat Completions `reasoning_effort` parameter. Use the same setting for both arms. Leave it unset to use the server default.

Read `reader_usage` from the committed assistant response. Input includes cached tokens. An absent receipt means unknown cost. These values describe the last model request only. The scripted actions have no billed inference.

### Can a small model pick the right sources?

We ran two sets of nine paired trials with [Qwen2.5-1.5B-Instruct Q4_K_M](https://huggingface.co/Qwen/Qwen2.5-1.5B-Instruct-GGUF/tree/91cad51170dc346986eccefdc2dd33a9da36ead9). Each pair used the same weights, question, measurements, input budget and 48-token output limit. The local model made one decision at the end of each run. The traversal, progress write and worker takeover followed the script above.

[The selection task](../internal/evalhost/horizon_brief_test.go) gives the model a row letter and the requested field of every complete visible measurement, ordered by source ID. This includes near matches. The model sees the search terms from the opening question. It chooses letters. The adapter copies the corresponding original records without consulting the answer key. Unknown and duplicate letters, malformed output and tool attempts fail. An exact answer needs both original records and no extras.

| Data seed | Context | Exact answers | Correct records | Wrong records | Invalid responses | Reader tokens in / out |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 64461 | Recent only | 0/9 | 0/18 | 11 | 1 | 926 / 48 |
| 64461 | Retained | 2/9 | 6/18 | 6 | 3 | 1,059 / 62 |
| 89371 | Recent only | 0/9 | 0/18 | 14 | 0 | 919 / 52 |
| 89371 | Retained | 3/9 | 10/18 | 4 | 2 | 1,049 / 62 |

The model recovered 16 of 36 requested records with retention. Only 5 of 18 answers were complete. Five retained answers had an invalid selection, all on page-number questions. The final readers consumed 2,232 tokens with retention and 1,945 with recency alone. Each of the 36 runs committed one progress write. See [every trial](../benchmarks/long-horizon/qwen2.5-1.5b-q4_k_m.csv), including the failures. The peak estimate covers the full projected request before selection. The last three columns come from the model server. This small experiment measures source selection after scripted work. It cannot establish autonomous task success or a general advantage across models.

Two separate exploratory readings of the 20-step site question (seed 64461) illustrate the difficulty of copying the measurements. With the full projected request, both replies were invalid. With `TestLocalSurveyBrief`, a reader gets all visible measurements and must copy entire records. Recent context yielded zero correct and two wrong records. Retention yielded one correct and four wrong records. Neither answer passed. These readings used different output limits and are excluded from the selection table.

To repeat the selection experiment, start [llama.cpp b7027](https://github.com/ggml-org/llama.cpp/releases/tag/b7027) on the local CPU. We used the Linux x64 build and GGUF SHA-256 `6a1a2eb6d15622bf3c96857206351ba97e1af16c30d7a74ee38970e434e9407e`. Token choices may vary across builds.

```sh
llama-server --offline --no-webui -m "$MODEL" --alias survey-local \
  --no-context-shift -ngl 0 -np 1 -c 1024 -b 64 -ub 64 --no-warmup \
  --jinja -t 2 -tb 3 --top-k 1 --temp 0 --seed 64461 --host 127.0.0.1 --port 35391
```

Run each seed from the checkout in another shell, restarting the server between seeds. The Go test exits nonzero whenever a retained answer fails. Keep the entire output for both arms.

```sh
export LAMP_RUN_LOCAL_HORIZON=1 LAMP_LOCAL_HORIZON_MODEL=survey-local
export LAMP_LOCAL_HORIZON_URL=http://127.0.0.1:35391/v1
LAMP_HORIZON_SEED=64461 go test -timeout 20m -count=1 -v -run '^TestLocalSurveySelection$' ./internal/evalhost
# Restart the same server, then change only the data seed.
LAMP_HORIZON_SEED=89371 go test -timeout 20m -count=1 -v -run '^TestLocalSurveySelection$' ./internal/evalhost
```

## Optional live reader

`TestLiveSurveyReader` uses the same scripted actions and recovery, then asks an OpenAI-compatible model to read the final projected request. Configure the [model endpoint](BENCHMARKS.md#run-with-your-own-model) and explicitly enable both switches. This schedules six final-answer requests before provider retries. A metered endpoint can incur charges.

```sh
LAMP_RUN_LIVE_SOTA_BENCH=1 LAMP_RUN_LIVE_HORIZON=1 \
  go test -timeout 20m -count=1 -v -run '^TestLiveSurveyReader$' ./internal/evalhost
```

The live reader cannot perform tool actions. Its answers are graded against the same private record set. Keep live results separate from the scripted measurements above.
