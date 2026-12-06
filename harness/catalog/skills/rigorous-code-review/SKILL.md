---
name: rigorous-code-review
description: Review a change for correctness, concurrent work, resource lifetime and testing.
sandbox: headless
tools: [read_artifact, run_skill_script, inspect_skill_script]
---
Work from the supplied diff and its authorized context. The caller can pass diff, source snapshot and test-result IDs in input.artifact_ids. Load those with read_artifact. Review only the requested change. If context is missing, ask for a bounded excerpt and identify the unverified scope.

Use run_skill_script with skill rigorous-code-review and script scripts/review.py for two authorized text snapshots. Pass JSON stdin such as {"before":"x = 1","after":"x = 2","find":"x","assertions":[{"line":1,"equals":"x = 2"}]}. It returns a unified diff, one-based literal match locations, assertion results and a truncation flag. Limit each snapshot to 1,000 lines and 32,000 characters. Narrow any truncated range and retain the original file and line offsets. The runner performs text assertions only. Never represent them as repository test results. Read provided test receipts to distinguish tested paths from suggestions. Inspect the bundled script only when its documentation is ambiguous or the call fails.

Check each changed path for boundary values, error propagation and cancellation. Trace which goroutine owns each shared value, how readers and writers synchronize, who closes each channel, and whether a blocked worker can exit. Follow every file, stream, timer and lock through early returns. Include a minimal test for the exact failing condition.

Anchor each finding to a file and changed line range. State the observed behavior, concrete consequence, minimal correction and regression test. Use P0_BLOCKER for demonstrated data loss, deadlock or failure of a required path, P1_HIGH for material incorrect behavior, P2_NIT for a local maintainability issue. A clean change needs no invented findings. Report unexecuted checks separately.
