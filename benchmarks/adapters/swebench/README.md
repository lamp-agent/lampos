# SWE-bench Lite and Verified

The adapter accepts an official JSONL export, or a directory containing `instances.jsonl`. Keep `instance_id`, `repo`, the 40-character `base_commit`, `problem_statement`, `version`, `test_patch`, `FAIL_TO_PASS` and `PASS_TO_PASS`. Both test ID columns accept JSON arrays and strings containing JSON arrays. Only the issue, repository and base commit enter the candidate prompt.

```sh
go run ./cmd/lamp-eval run --suite swebench --require-pass
go test -race ./benchmarks/adapters/swebench
```

The default case uses the current `computer-operator` blueprint and a deterministic candidate. Git creates a private base index from the embedded files and extracts the submitted difference. Each verifier starts over at that base and applies the held-out test patch. The miniature executes a bounded integer expression in Goja with a checked function grammar. The verifier must observe the original failing test, the existing passing test and both outcomes after the fix.

## Provision an isolated evaluation host

Set up the signed computer service and lease callback using the evaluation host instructions. For each instance, provision a Linux image with a clean checkout at the exact base commit. The image needs Bash, Git, Python 3, GNU `/usr/bin/timeout`, the pinned SWE-bench harness v4.1.0 importable by `python3 -I`, and the repository's installed test environment. The Python harness sources `/opt/miniconda3/bin/activate` and selects environment `testbed`. Supply installation wheels and other resources locally. Install dependencies before sealing the image. Run a clean baseline before admitting it to a model comparison. [Signed evaluation host](../README.md#signed-hands-host) · [Official harness v4.1.0](https://github.com/SWE-bench/SWE-bench/tree/v4.1.0)

The following final provisioning steps preserve the absolute `/testbed` path used by editable installs and the official harness. Use the dataset's exact 40-character commit as the build argument, and keep the checkout self-contained with a real `.git` directory.

```dockerfile
USER 0
ARG SWE_BASE_COMMIT
RUN test -d /testbed/.git \
 && test "$(git -c safe.directory=/testbed -C /testbed rev-parse HEAD)" = "$SWE_BASE_COMMIT" \
 && mkdir -p /opt/lamp \
 && mv /testbed /opt/lamp/swe-base \
 && chmod -R a+rX /opt/lamp/swe-base \
 && ln -s /tmp/testbed /testbed
LABEL io.lamp.swe.layout="readonly-tmpfs-v1" io.lamp.swe.base-commit="$SWE_BASE_COMMIT"
```

Start `lamp-computerd` with its Docker driver, evaluation enabled and `--swe-manifest /path/to/approved-instances.json`. The manifest is a JSON array with one entry per instance. Each entry contains the dataset's `instance_id`, `repo`, `base_commit`, the immutable local `image_id` including its `sha256:` prefix, and `test_patch_sha256`, the lowercase SHA-256 of the UTF-8 bytes in the decoded `test_patch` field. Obtain the image ID with `docker image inspect --format '{{.Id}}' IMAGE`. Configure the service's maximum job runtime and its resource limits for the largest admitted instance.

Each source read, diff extraction, baseline and candidate verification uses a fresh network-isolated container with a read-only root, no Linux capabilities, disabled shared-memory IPC and the operator's CPU, RAM, swap and PID ceilings. Admission verifies the pinned image ID, layout label, commit and absence of declared volumes. The helper checks the actual immutable checkout, read-only mount and disk bound. Reads use the immutable tree. Diff extraction and verification copy the complete checkout, including Git metadata and local build outputs, into a size-limited `/tmp` filesystem. The checkout, temporary files and test logs share `workspace_quota_mb` and charge the memory cgroup. Size both ceilings for the instance. Tests that need to write outside the scratch filesystem require changes to the provisioned test environment. An exhausted quota fails the operation.

The candidate reads text up to 64 KiB per file and can list each directory with its virtual `.lamp-files`. It submits a unified patch through the scoped `.lamp-patch` file. The grader applies the normalized diff in a separate clean verifier, applies the official test patch through the harness, and parses the two sets of test results. An unestablished clean baseline produces an execution error, visible separately from a failed candidate.

```sh
go run ./cmd/lamp-eval run --suite swebench \
  --dataset-dir /datasets/SWE-bench_Verified/instances.jsonl \
  --config lamp.eval.yaml --agent-id computer-operator \
  --k 1 --out-json verified.json --out-md verified.md
```

Use the actual split, case coverage, immutable image IDs, Agent revision, model, trial count and resolution rate when publishing results. The bundled miniature measures the integration path. A Lite or Verified score requires running that dataset. [Official evaluation guide](https://www.swebench.com/SWE-bench/guides/evaluation/)
