# LampOS SDK compatibility

For a Gateway upgrade, check which clients can keep using `/v1/agent-api`
and which features require a coordinated rollout. Use the LampOS source
tag to identify an SDK build. The [Python package](https://github.com/lamp-agent/lampos/blob/v1.3.0/sdk/python/pyproject.toml)
and [TypeScript package](https://github.com/lamp-agent/lampos/blob/v1.3.0/sdk/typescript/package.json)
in LampOS v1.3.0 both declare version `1.0.0`. LampOS v1.4 includes
SDK `1.1.0`. LampOS v1.5 and v1.6 include SDK `1.2.0`. LampOS v1.7 adds
calendar preparation and inbox metrics in SDK `1.3.0`. LampOS v1.8 adds
memory corrections and recent answer references in SDK `1.4.0`.
LampOS v1.9 adds call handoffs and file downloads in SDK `1.5.0`.
LampOS v1.10 adds the creator's paginated [evolution history](BOUNDED_OPTIMIZATION.md)
in SDK `1.6.0`. Omitting the history window preserves the previous list response.
The checks build source from Git.

## Compatibility matrix

| Client source | Gateway | Coverage | Check |
| --- | --- | --- | --- |
| v1.3.0 through v1.10.0 Python | Current checkout | Personal, business and creator HTTP flows below | [Released SDK check](../sdk/test_compatibility.py) |
| v1.3.0 through v1.10.0 TypeScript | Current checkout | Same flows, built from each original lockfile | [Released SDK check](../sdk/test_compatibility.py) |
| Each pinned release ↔ checkout, within one language | Current checkout | Upgrade and rollback during a pending approval | [Python](../sdk/compat_handoff.py) and [TypeScript](../sdk/compat_handoff.mjs) |
| Current Python and TypeScript | Same checkout | Shared OpenAPI requests and client tests against a local Gateway | [Contract suite](../sdk/test_contracts.py) |
| Current Python and TypeScript | Same checkout, split services and PostgreSQL | Evaluation jobs, application rotation, feedback and evolution | [Creator suite](../sdk/test_creator_stack.py) |
| New clients | Older Gateway | Keep new features disabled until the service upgrade finishes. | No automated gate |

## What the released clients exercise

Each SDK runs three original tests against a fresh local `lampd` built
from the checkout under test. Requests use real HTTP and server-sent
events. The model and webhook receiver run on loopback.

| Flow | Required observations |
| --- | --- |
| Personal | Login and refresh, answer a question, edit an approval, resume an event stream, fork and rewind a session, read memory evidence and request a call ticket. |
| Business | Ingest a passive group message, exchange an app credential for a bearer, reject an unrelated actor with 403, reject a conflicting message with 409, deduplicate a retry, read the completed answer and verify the signed webhook after a 503 retry. |
| Creator | Publish a second Agent revision, read it back and reject stale reads with 409 and stale publications with 412. |

The released-client check uses temporary storage. The PostgreSQL-only
sections of the creator tests run separately with the current SDKs.
A call ticket covers admission only. Media transport needs its own tests.

## Changing SDK versions during an approval

For each pinned tag, both languages run the same scenario twice. First the
released SDK submits the request and the checkout SDK takes over. Then the
checkout SDK starts a fresh run and the released SDK takes over. The Gateway
stays on the checkout build. This tests a client rollback only.

1. The first client stops at a canvas approval and saves its stream cursor.
   A second client signs in independently as the same user. Retrying the
   message must return the same run. A different message under the same
   key must return 409.
2. A different user cannot approve the edit (404). The owner edits and
   approves the draft, then resumes from the first client's cursor. The
   stream must advance, resolve the same interaction and tool call, report
   one canvas creation and finish successfully.
3. The first client retries the identical approval and attempts to replace
   it with a rejection (409). It checks the completed run, user and assistant
   messages and a single tool result in history. It then selects the edited
   line at revision 1. The Gateway must reject the original text (400) and
   accept the approved content.

## Run the upgrade check

Use Git, Go from [go.mod](../go.mod), Python 3.12 and Node.js 24 with npm.
From the repository root in a virtual environment, run

```sh
git fetch origin refs/tags/v1.3.0:refs/tags/v1.3.0 refs/tags/v1.4.0:refs/tags/v1.4.0 refs/tags/v1.5.0:refs/tags/v1.5.0 refs/tags/v1.6.0:refs/tags/v1.6.0 refs/tags/v1.7.0:refs/tags/v1.7.0 refs/tags/v1.7.1:refs/tags/v1.7.1 refs/tags/v1.8.0:refs/tags/v1.8.0 refs/tags/v1.9.0:refs/tags/v1.9.0 refs/tags/v1.10.0:refs/tags/v1.10.0
python -m pip install -r sdk/requirements-test.txt
python sdk/test_compatibility.py
```

The fetch is optional if all pinned tags are already local. Use a Git checkout
with the selected tags. A source archive cannot establish the baseline.
The script verifies each tag against its pinned commit before running the
archived code.
Use `--baseline v1.4.0` to check just one release.
It extracts both SDKs, their tests and fixtures to a temporary directory,
runs Python without installed site packages and builds TypeScript with
`npm ci` and each build's pinned compiler. It compiles the working copy
in a fresh directory, even when the package version matches a release.
With dependencies cached, set `npm_config_offline=true` to keep npm offline.
Each language must pass all three original HTTP tests and both handoffs
per release. A missing or mismatched tag, a skipped scenario or a failed
assertion fails the check. To test an existing local build, supply
`--lampd /path/to/lampd`.

For a new baseline, add the source tag and full release commit to
`BASELINES` in [the check](../sdk/test_compatibility.py). Verify that the
archived test names still select the required paths, run the full matrix
and update the table and fetch command above.

## Enabling business outcomes

Keep existing workloads on the established operations while upgrading the
Gateway, Runtime and evolution workers. Upgrade the business application
and creator clients before publishing a suite with
[`state_check`](../sdk/README.md#check-the-final-state-and-count-side-effects).
The v1.3.0 clients lack the business outcome reporting methods.

Verify that the application can [report the result of each eligible run](BUSINESS_CANARY.md#verify-business-outcomes)
in both cohorts before starting a canary. An outstanding receipt blocks
promotion. Keep compatible workers and clients in place until affected
jobs and canaries finish.
