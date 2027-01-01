# Check a LampOS release candidate

Push the candidate commit to `main` and wait for CI. On GitHub, run **LampOS
Release** manually on `main` to rehearse the build and read the CI evidence.
Manual runs cannot stage images or publish a release.

For a release, push the matching version tag on that same commit. The
[release workflow](../.github/workflows/release.yml) waits up to 70 minutes
for three successful `push` runs on **each** of `main` and the tag. The
read-only job prints links to the exact attempts it accepted.

| Workflow | Required jobs on each ref |
| --- | --- |
| `ci.yml` | SDK, delivery, Web, Go and PostgreSQL persistence |
| `resilience-native.yml` | Windows and macOS |
| `service-smoke.yml` | Computer and distributed acceptance |

The `recovery` job must also pass on the exact `main` commit. It tests recovery
and isolation on a second PostgreSQL primary. The tag push skips this job.

The [checker](release_checks.py) resolves each [workflow file](https://docs.github.com/en/rest/actions/workflows#get-a-workflow)
in the current repository. It selects the newest [push run](https://docs.github.com/en/rest/actions/workflow-runs#list-workflow-runs-for-a-repository)
for that file, ref and commit SHA. The workflow and the last execution of
every required [job](https://docs.github.com/en/rest/actions/workflow-jobs#list-jobs-for-a-workflow-run)
must succeed. A partial rerun retains results for jobs it did not repeat.
Additional conditional jobs can skip when the workflow succeeds. Update
`REQUIRED` and the checks together when renaming a required job.

The workflow checks again before registry staging and publication. Each
check reads a snapshot. GitHub can start a new run after the last read.
Protect release tags and avoid starting another CI run during publication.

## Resume a blocked release

- If a runner failed transiently, [rerun the failed jobs](https://docs.github.com/en/actions/how-tos/manage-workflow-runs/re-run-workflows-and-jobs)
  in the affected CI run. Once all push checks pass, choose **Re-run failed
  jobs** in the original LampOS Release run to reuse its archives.
- If CI is queued or GitHub was unavailable, wait for the original push
  checks to finish and retry the failed release jobs.
- A missing push run cannot be replaced by a pull request or manual run.
  Restore the affected workflow, push a corrected commit to `main` and use
  a fresh version tag. Avoid a tag named `main` or a branch named after a
  release tag. The Actions run list uses the same short names for both.

Run `python -B deploy/tests/release_checks_test.py` with Python 3.12 and
PyYAML to test the decision logic locally without a GitHub token.
