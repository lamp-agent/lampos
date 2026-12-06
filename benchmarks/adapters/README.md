# External benchmark adapters

Each adapter ships synthetic offline samples. Run a sample with `go run ./cmd/lamp-eval run --suite SUITE --k 1`. Mount an authorized dataset locally and pass its path through `--dataset-dir` to select other cases. Preserve the upstream revision, split, actor, grader and observed coverage alongside reported rates. The examples below assume a configured lamp provider file for the actor.

```sh
go run ./cmd/lamp-eval run --suite gaia --dataset-dir /datasets/gaia/validation --config lamp.eval.yaml
go run ./cmd/lamp-eval run --suite taubench --dataset-dir /datasets/tau-bench --config lamp.eval.yaml --k 3
go run ./cmd/lamp-eval run --suite longmemeval --dataset-dir /datasets/longmemeval/longmemeval_s_cleaned.json --config lamp.eval.yaml
go run ./cmd/lamp-eval run --suite osworld --dataset-dir /datasets/OSWorld --config lamp.eval.yaml
```

## GAIA

The loader accepts `metadata.jsonl` at the dataset root, in `validation`, or in `2023/validation`. Keep each referenced attachment as a regular sibling of the split file. For a Parquet release, export the authorized split to JSONL with the official columns `task_id`, `Question`, `Level`, `Final answer` and `file_name`, and materialize its attachments. The dataset fingerprint includes the attachment contents. The episode receives the question and staged file, and mounted cases use the configured chat provider. The grader receives the reference answer and applies the GAIA normalization rules. Use a split with available answers for scored local evaluation. The upstream dataset has access and redistribution conditions. [Official GAIA dataset and format](https://huggingface.co/datasets/gaia-benchmark/GAIA)

## Tau-bench

The bundled `testdata/tasks.json` contains synthetic retail and airline business records. Its multi-turn conversation uses a scripted customer by default. The grader checks the final business-state hash and required outputs. A configured `eval.user_sim` can supply customer replies.

For original Sierra Tau-bench, mount the checkout at commit `59a200c6d575d595120f1cb70fea53cef0632f6b` and point `--dataset-dir` at its root. The adapter reads the two domains' `tasks_test.py` literals, JSON databases and policy, verifies the upstream tool fingerprints, and executes against fresh per-trial state. The bridge uses Python 3.9+ and the standard library. Set `LAMP_TAU_PYTHON` when the interpreter is outside the search path. A mismatched toolset is reported as an error. [Official Tau-bench revision](https://github.com/sierra-research/tau-bench/tree/59a200c6d575d595120f1cb70fea53cef0632f6b)

## LongMemEval

Pass an official JSON array, JSONL file, or a directory containing exactly one JSON or JSONL split. For a mounted split the index retains question metadata, dates and content digests. The adapter rereads and verifies one indexed record per episode, with limits of 64 MiB per question, 32 GiB per split, 100,000 questions and 64 MiB of index metadata. Timestamped haystack sessions feed the lamp context pipeline before the question is asked. The expected answer is held by the grader.

The built-in cases exercise chronological updates and abstention. The default grader uses normalized exact answers. For mounted data the CLI selects rubric grading when `--config` supplies an `eval.judge` route. Use the split filename when a downloaded directory has several variants, and record the split and grading mode. [Official LongMemEval data and protocol](https://github.com/xiaowu0162/LongMemEval)

## OSWorld

Point the loader at the checkout containing `evaluation_examples/examples`, a directory containing `examples`, or an extracted case directory. The official `test_all.json` beside `examples` determines membership and application category when present. A missing listed task makes loading fail. Local assets referenced by `upload_file` must be available beneath the mount. Each trial gets a separate workspace. The offline actor handles the two synthetic instructions and the upstream directory rename form. A configured chat actor selects supported file, directory or browser actions one step at a time. State probes inspect the resulting workspace independently of the actor's answer.

Supported setup includes local file staging, opening staged HTML and an argv-based `touch` operation. Supported getters inspect file presence, text or SHA-256, DOM presence or text, and an argv-based `cat` result. The `command_exit` extension reads the observed exit status of `test -f`; its exact-match expectation is 0 or 1. DOM probes support IDs, classes and tag selectors. Exact-match rule expectations supply the oracle. Start a dedicated `lamp-computerd` with `--enable-eval` to run the supported actions and probes on its isolated Hands host. Tasks requiring another VM setup action, shell script, getter or post-configuration remain visible in a full manifest as errored trials. Report the number of scored cases alongside any success rate. [Official OSWorld tasks and evaluator](https://github.com/xlang-ai/OSWorld)

At upstream commit `98c0c7082d428ab7c713446b7e740b9c502374d9`, the adapter discovered all **368** official cases across ten application categories. **One** of 24 `os` cases has a supported setup, action and grader. The remaining 367 include the other OS cases and every Chrome, GIMP, LibreOffice Calc/Impress/Writer, multi-app, Thunderbird, VLC and VS Code case. Their requirements include native application snapshots, binary documents and media, terminal output, downloads, authenticated websites and application-specific evaluators. For instance, recursive photo-copy tasks need the original image assets and file-set checks; Chrome's bookmark tasks inspect its persistent profile. Static HTML and UTF-8 file probes cannot validate those outcomes. [Pinned upstream manifest](https://github.com/xlang-ai/OSWorld/blob/98c0c7082d428ab7c713446b7e740b9c502374d9/evaluation_examples/test_all.json)

The supported upstream task renames a directory on the desktop. The adapter translates a literal directory-creation recipe into initial sandbox state, recognizes the upstream desktop-focus gesture and translates its paired directory predicates into two read-only checks. The new directory must exist and the old one must be absent. Directory names come from the mounted configuration and the actor receives only the instruction and initial layout. No upstream program is executed. To reproduce the positive control with the original configuration, run `go run ./cmd/lamp-eval run --suite osworld --dataset-dir benchmarks/adapters/osworld/upstream_testdata --k 1 --require-pass`. The checked-in upstream JSON carries the upstream Apache 2.0 license. This exercise measures adapter coverage with a deterministic actor. [Original task and evaluator](https://github.com/xlang-ai/OSWorld/blob/98c0c7082d428ab7c713446b7e740b9c502374d9/evaluation_examples/examples/os/e0df059f-28a6-4169-924f-b9623e7184cc.json)

### Signed Hands host

For a dedicated remote computer, set `LAMP_EVAL_HANDS_MODE=signed` and `LAMP_EVAL_HANDS_URL` to the computer service's HTTPS origin. The CLI exposes a private lease-check callback on `LAMP_EVAL_HANDS_LEASE_LISTEN` (for example, the CLI host's private IP and port 8193). Configure its TLS certificate and private key **paths** through `LAMP_EVAL_HANDS_TLS_CERT` and `LAMP_EVAL_HANDS_TLS_KEY`. Give the CLI an evaluation Runtime signer through `LAMP_RUNTIME_ED25519_SEED`, `LAMP_RUNTIME_KEY_ID` and the rollout's `LAMP_IDENTITY_JWKS_FILE` or `LAMP_IDENTITY_JWKS`.

On the computer host set `--enable-eval --runtime-url https://eval-cli.internal:8193`, replacing the example hostname with the CLI callback's certificate name. Configure the computer service's own signer and the same evaluation public-key trust set. Both HTTPS clients verify the server certificate against their trusted CAs. Each trial binds its tenant, user, session, run, agent ID and revision to a short renewable lease. Candidate operations require an `eval:action:<tool_name>` grant for that operation. Setup, grader probes and cleanup each use their own scope under `eval:sandbox`. An outbound action or probe refreshes the idle deadline. The default idle and absolute trial limits are five minutes and one hour, configurable through `LAMP_EVAL_HANDS_IDLE_TTL` and `LAMP_EVAL_HANDS_TRIAL_TTL`. Cleanup revokes the lease. Keep the signers and callback within the evaluation deployment.

The default offline example uses an authenticated loopback development service. The shared-token option `LAMP_EVAL_HANDS_TOKEN` belongs to the loopback development path. Leave it unset in signed mode. Local signed testing can use a loopback HTTP callback without TLS certificate files.

## SWE-bench Lite and Verified

The coding candidate reads a base checkout through scoped computer tools. A separate clean verifier evaluates its Git diff against repair and regression tests. Run the embedded miniature offline or mount a licensed JSONL split with preloaded instance images. [SWE-bench adapter and host setup](swebench/README.md)
