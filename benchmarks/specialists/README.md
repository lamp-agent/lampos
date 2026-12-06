# lamp specialist benchmarks

This corpus contains 23 original, synthetic cases. The GAIA, SimpleQA, TravelPlanner and DABench names describe evaluation styles. These slices contain no official benchmark tasks and their results are not comparable to official leaderboard scores.

| Specialist | Cases | Evidence required |
| --- | ---: | --- |
| `sys.deep-researcher` | 4 | A two-hop answer with independent corroboration for both hops, under a date cutoff |
| `sys.cross-verifier` | 4 | An ordered verdict per claim, including numerical distortion, unavailable sources and a clean control |
| `sys.code-reviewer` | 5 | Correct diff line, category and severity for a counter race, half-open range or unclosed file, with two clean controls |
| `sys.travel-planner` | 5 | A valid itinerary or a correct infeasibility result. The verifier independently checks directed transfers, day and opening windows, return, lodging, meals and final cost |
| `sys.data-analyst` | 5 | Exact grouped aggregation within 1e-6, missing-cell count and an actual SVG with visible, proportional bars. Accepted artifacts contain only SVG and rectangle elements |

## Reproduce the checked-in release evidence

Run from the repository root.

```sh
go run ./cmd/lamp-eval specialists --baseline-check \
  --out-md docs/BENCHMARK_SCORECARD.md \
  --out-badges api/specialists/baseline.json
go test -race ./benchmarks/specialists ./cmd/lamp-eval
```

This default mode runs deterministic reference programs on the public inputs. The reference solver receives a `Task` without a gold field. A separate grader uses the frozen answer key. For travel, the key only specifies feasibility and the grader accepts any schedule meeting the constraints. The chart grader parses and measures the artifact itself. Negative tests mutate otherwise correct answers and check the failing case ID.

A reference badge identifies reproducible version-one fixture evidence. Measuring an Agent or a provider requires a separate run. The grader and threshold calculation are shared. Each case is attempted once. Pass@1 counts wholly correct cases, constraint satisfaction counts individual rubric checks, and the unsupported-output rate counts cases with an unsupported claim or invalid result. Precision and recall aggregate evidence items across each slice. A failed check, unavailable provider or incomplete predictions cannot produce a reference release badge.

## Measure a configured Agent

```sh
go run ./cmd/lamp-eval specialists --agent sys.deep-researcher \
  --agent-version 1 --live --config deploy/configs/lamp.dev.yaml \
  --baseline-check --out-md measured.md
```

Set the provider endpoints and credentials in the selected configuration. This makes model requests for the selected tasks. The evaluator creates an isolated authorized parent, commits a delegation source, runs the selected published blueprint and verifies the observed revision. Only case instructions and input are supplied. The returned typed synthesis must include the requested JSON answer in its `detail` string. The analyst can use `chart_svg` for inline artifact bytes. An empty or malformed answer fails grading.

Use `--min-pass-at-1`, `--min-constraint-satisfaction` and `--max-hallucination-rate` to set a shared pass line for an experiment. For individual thresholds, pass `--thresholds path.json` and supply exactly the selected Agent IDs with these three fields for each.

```json
{"sys.deep-researcher":{"min_pass_at_1":1,"min_constraint_satisfaction":1,"max_hallucination_rate":0}}
```

## Score captured predictions

```sh
go run ./cmd/lamp-eval specialists --agent sys.data-analyst --out-tasks tasks.json
go run ./cmd/lamp-eval specialists --agent sys.data-analyst \
  --predictions predictions.json --baseline-check --out-md recorded.md
```

The task export contains public case IDs, prompts, typed JSON inputs and the per-slice `dataset_sha256`. Bind each recorded prediction group to its Agent ID, positive integer revision and exact corpus digest. The import is an array. Each group contains one answer per exported case ID. Use the actual digest and complete the full slice. The following excerpt shows the file structure.

```json
[
  {
    "agent_id": "sys.data-analyst",
    "agent_version": 2,
    "dataset_sha256": "<digest from task export>",
    "answers": {
      "<exported case ID>": {
        "output": {"values": {"a": 10}, "nulls": 0},
        "artifacts": {"chart.svg": "<base64-encoded SVG bytes>"}
      }
    }
  }
]
```

The corpus digest covers task instructions, public inputs, answer keys, ordering and grading version. Recorded files are user-supplied evidence. They do not establish that a named model or Agent actually produced an answer. Neither captured predictions nor the reference CLI can promote a blueprint.
