# When does a swarm help?

If three short records fit in one context, start with one Agent and parallel reads. On the order task below, adding four specialists preserved the same evidence and made the same decisions at four times as many model steps. This comparison isolates execution overhead and evidence delivery. It leaves open whether stronger specialists improve harder decisions.

## Reproduce the comparison

Run with Go 1.24 or later. No model service is required.

```sh
for seed in 1703 127 64461; do
  GOMAXPROCS=3 LAMP_DISPATCH_SEED=$seed \
    go test -count=3 -v -run '^TestDispatchComparison$' ./internal/evalhost
done
```

Each `dispatch_score=` line contains one JSON result. Each pair starts from the same generated order in a fresh in-memory store. The clock covers submission through observation of the terminal parent run, with 1 ms polling. Compare latencies on the same machine without the race detector. To check metering, the local adapter and the invalid citation control as well, run `go test -race -count=1 -run '^TestDispatch' ./internal/evalhost`.

## What each arm does

The [fixture](../internal/evalhost/dispatch_fixture_test.go) generates independent order, inventory and shipping records with source IDs. Four randomly named depots include cheaper distractions with insufficient stock or late delivery. A valid shipment requires the lowest cost among feasible routes. The answer key is fixed during generation. The [scripted policy](../internal/evalhost/dispatch_policy_test.go) gets only the order ID and data delivered to its current model request.

* **Single Agent** requests all three reads in one batch. It joins records by depot, decides, and can register a shipment.
* **Swarm** uses `spawn_swarm` with an `ALL` barrier. Three concurrent readers pass their summaries to a dependent decision Agent. Only the parent may register a shipment. The same decision rule runs on the records received by the dependent Agent.
* Both use the same domain tools, with 12 ms of simulated service time per read. Both provide `ReadyTools` hints for the immutable reads and enable safe speculative prefetch. This matters because durable receipt commits are ordered. `PeakReads` measures simultaneous physical reads.

The [trial](../internal/evalhost/dispatch_trial_test.go) runs the DynamicHarness workers, checkpoints, quota ledger, tool dispatch, local approvals and swarm barriers. Both arms share the same limits per trial across all runs combined. They allow 96,000 tokens, 12 model steps and 6 tool calls, with at most 1,024 output tokens per step. Each child requests 16,000 tokens from the same pool. `HeldTokens` sums prompt and output reservations once per model attempt. A scripted step produces no billed token receipt.

The grader checks exact evidence and decisions from committed history, one physical read per source, the root operation ID, register contents and resulting inventory. It also checks child identities, statuses, wave order and the records actually seen by the dependent Agent. A correct message alone cannot pass. In the failed case both arms see an unavailable inventory source. The swarm reader additionally fails after receiving that response. The dependent Agent must never start. The parent must request review and cite both surviving sources.

## Scripted observations

Three seeds, three repeats, four scenarios and two arms on Linux with `GOMAXPROCS=3`. Each cell shows **single / swarm**. Model steps and tool calls are per trial. Times are sample medians in milliseconds.

| Scenario | Required outcome | Model steps | Tool calls | Elapsed ms |
| --- | --- | ---: | ---: | ---: |
| Feasible order | One shipment | 3 / 10 | 4 / 5 | 17.8 / 24.1 |
| No feasible route | Hold | 2 / 9 | 3 / 4 | 16.0 / 22.5 |
| Missing route record | Review | 2 / 9 | 3 / 4 | 16.1 / 21.2 |
| Failed inventory read | Review | 2 / 8 | 3 / 4 | 16.2 / 20.3 |

Each arm passed 36/36 trials and cited 90/90 available sources. Each registered nine shipments with zero repeated attempts. All 72 runs reached three concurrent reads. The single Agent used 81 model steps and 117 tool calls overall. The swarm used 324 and 153, respectively, including one orchestration call per trial. Timings include simulated reads and local worker scheduling. No inference, network service, or PostgreSQL latency was measured.

## Optional local decision model

Point the following test at an OpenAI-compatible Chat Completions server on a literal loopback IP. It sends no credentials and uses no proxy or redirect. The default base URL is `http://127.0.0.1:11434/v1`.

```sh
LAMP_RUN_LOCAL_DISPATCH=1 LAMP_LOCAL_DISPATCH_MODEL=my-local-model \
  LAMP_LOCAL_DISPATCH_URL=http://127.0.0.1:11434/v1 \
  go test -timeout 20m -count=1 -v -run '^TestLocalDispatchComparison$' ./internal/evalhost
```

This mode replaces the decision rule with one local request per trial, eight in total. Reads, delegation and execution remain scripted. The request contains the same instructions and only the records visible at the decision step. The local model cannot call tools. A proposed dispatch is applied only to the trial's local register. Incorrect citations, malformed answers and unwanted writes count as failures. `LocalCalls` is a subset of `ModelCalls`. `LocalInputTokens` and `LocalOutputTokens` use provider receipts when supplied. Keep these runs separate from the scripted timings.

### What happened with a small decision model?

We used the [same local Qwen2.5 1.5B server](LONG_HORIZON.md#can-a-small-model-pick-the-right-sources) with the data seed `1703`. For each scenario, both strategies produced the same measured outcome and decision-token counts. The server did not constrain the output to a JSON schema.

| Scenario | Single Agent | Swarm | Proof records per arm | Register writes per arm | Decision tokens in / out per arm |
| --- | --- | --- | ---: | ---: | ---: |
| Dispatch | Failed | Failed | 0/3 | 0 | 390 / 346 |
| Hold | Failed | Failed | 0/3 | 0 | 390 / 337 |
| Missing source | Failed | Failed | 0/2 | 0 | 296 / 200 |
| Failed reader | Failed | Failed | 0/2 | 0 | 313 / 249 |

None of the eight runs completed with a usable decision. Leaving the register untouched was the correct final state in three scenarios, but those cases still required a decision with evidence. The additional Agents did not help this reader. The result describes four orders with one set of weights and one decision prompt.

```sh
LAMP_RUN_LOCAL_DISPATCH=1 LAMP_LOCAL_DISPATCH_MODEL=survey-local \
  LAMP_DISPATCH_SEED=1703 LAMP_LOCAL_DISPATCH_URL=http://127.0.0.1:35391/v1 \
  go test -timeout 20m -count=1 -v -run '^TestLocalDispatchComparison$' ./internal/evalhost
```

Inspect all eight `dispatch_score` lines even when the test exits nonzero. `StateOK` covers the register. `Success` also requires the correct reply, source references and execution path.
