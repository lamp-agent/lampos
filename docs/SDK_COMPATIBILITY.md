# LampOS SDK compatibility

For a Gateway upgrade, check which clients can keep using `/v1/agent-api`
and which features require a coordinated rollout. Use the LampOS source
tag to identify an SDK build. The [Python package](https://github.com/lamp-agent/lampos/blob/v1.3.0/sdk/python/pyproject.toml)
and [TypeScript package](https://github.com/lamp-agent/lampos/blob/v1.3.0/sdk/typescript/package.json)
in LampOS v1.3.0 both declare version `1.0.0`. LampOS v1.4 includes
SDK `1.1.0` and v1.5 includes `1.2.0`. The checks build source from Git.

## Compatibility matrix

| Client source | Gateway | Coverage | Check |
| --- | --- | --- | --- |
| v1.3.0 and v1.4.0 Python | Current checkout | Personal, business and creator HTTP flows below | [Released SDK check](../sdk/test_compatibility.py) |
| v1.3.0 and v1.4.0 TypeScript | Current checkout | Same flows, built from each original lockfile | [Released SDK check](../sdk/test_compatibility.py) |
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

## Run the upgrade check

Use Git, Go from [go.mod](../go.mod), Python 3.12 and Node.js 24 with npm.
From the repository root in a virtual environment, run

```sh
git fetch origin refs/tags/v1.3.0:refs/tags/v1.3.0 refs/tags/v1.4.0:refs/tags/v1.4.0
python -m pip install -r sdk/requirements-test.txt
python sdk/test_compatibility.py
```

The fetch is optional if both tags are already local. The script verifies
each tag against its pinned commit before running the archived code.
Use `--baseline v1.4.0` to check just one release.
It extracts both SDKs, their tests and fixtures to a temporary directory,
runs Python without installed site packages and builds TypeScript with
`npm ci` and the pinned compiler. It requires three passing HTTP tests per
language per release. A missing or mismatched tag, a skipped scenario or a failed
request fails the check. To test an existing local build, supply
`--lampd /path/to/lampd`.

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
