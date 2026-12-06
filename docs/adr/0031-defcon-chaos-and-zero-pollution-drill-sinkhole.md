# ADR 0031 · Isolated resilience drills and coordinated degradation

Accepted for lamp. A GameDay may exercise the same admission, execution and delivery code as a customer request. Its authority covers one synthetic compartment. A separate operator control determines how live services respond to resource pressure.

## Identity and admission

The principal determines the compartment. Personal drill tenants use `drill_<id>`. Business tenants use `app.drill_<id>` and their app ID is `drill_<id>`. Both require a `drill_*` user. The namespace accepts bounded lowercase ASCII identifiers. Mixed owners, reserved alternatives such as `__chaos_*`, and inconsistent classes fail closed. Ordinary owners derive `LIVE`. Derived passports carry the traffic class and drill ID. [Compartment contract](../../api/traffic/compartment.go) · [Identity](../../pkg/identity/chaos.go)

The gateway handles a drill marker before normal request dispatch. It authenticates the principal and checks a separately signed, short-lived Ed25519 grant for the drill, user, application, fault rules and audience. A real credential paired with a chaos token receives HTTP 403 with category `POLICY_VIOLATION`. The grant can be reused for an authorized reconnect by the same owner during its two-minute maximum lifetime. Keep the drill signing key offline and install only its public verification set at the gateway. [Gateway router](../../gateway/drill_ingress.go)

The public drill host has its own repository, workers, bounded request budget and local model. Its route table allows selected conversation operations. A verified synthetic application can submit business messages to `dot-default` or an existing room of that Agent. The compartment fixes the app, owner and human actor. Its worker reattaches the signed drill grant and its private outbox delivers committed business notifications to the compartment's inspector. Unknown routes and attempts to open live sessions, business callbacks, personal devices or production administration fail closed. A session-scoped drill sandbox job can perform bounded in-memory file operations in a fresh workspace. It discards its files on return. Host expiry cancels active requests and releases the private runtime. With Valkey, any replica can reopen the bounded conversation, run and journal checkpoint under the synthetic owner's namespace. A fenced writer holds the compartment while its private worker runs. Concurrent readers can follow the journal, and the original retention deadline bounds every key. A gateway with memory-only storage and no shared cache keeps the conversation in its own process.

## Effects, persistence and recovery

The execution kernel derives traffic class again from the stored session before dispatch. An authorized shadow tool uses static schemas and deployment-owned fixtures. Direct calls, resumed durable steps and nested Code Mode calls cross the same boundary. Mandatory grant, schema and information-flow checks apply there. An intercepted call records its scope, operation ID, arguments, timestamp and result. Retrying a durable mutation uses the stable operation ID and the worker's lease fence. [Kernel dispatch](../../harness/engine/shadow_tools.go) · [Tool sink](../../pkg/resilience/sink.go)

`HERMETIC` is the default for reads as well as writes. In `PASSTHROUGH_READONLY`, a declared read may contact its configured test twin on an explicit HTTPS loopback IP and port. TLS authenticates the dedicated server key against the configured SHA-256 SPKI pin before sending arguments. The request carries `X-Lamp-Traffic-Class: drill-shadow`. The transport bounds response size and time and disables redirects. Reserve that listener for synthetic data. A mutation, an idempotent operation, or a read with no configured twin receives a synthetic result. The outbox independently intercepts synthetic notifications before resolving business endpoints or credentials. Its PostgreSQL transaction records a scoped inspection receipt and acknowledges the leased event together. [Outbox](../../pkg/outbox)

For deployments exercising persistent fixtures, PostgreSQL stamps owner, session, run and outbox provenance and protects it on update. Valkey keys include `lamp:drill:<id>:` and object keys live under `quarantine-drill/<id>/`. Synthetic rows are excluded from production learning and evaluation harvesting. Synthetic tool and token accounting uses separate budgets. Retirement closes the namespace to new work. The erasure coordinator purges live storage for retired owners and preserves its tombstones and audit evidence. SQL retention requires a running erasure-enabled scheduler with the correct storage binding. [PostgreSQL migration](../../deploy/postgres/migrations/0024_synthetic_drill_isolation.up.sql) · [Retirement](../../pkg/compliance/drills.go)

A fault grant installs bounded local behavior for the authorized request. Durable execution retains an opaque handle scoped to the worker's verified grant, owner, session and run. A missing or expired handle cannot reactivate a fault. The checkpoint experiment stops the synthetic worker after a committed step boundary so a successor must recover through the normal lease and journal rules. [Fault fixtures](../../pkg/resilience/chaos)

## Operating under pressure

The gateway detaches inbound trace context and baggage before verifying a marked request. Drill work stays out of production OTel and Langfuse exports, GenAI content capture, application logs, token and cost counters, and automatic degradation samples. A drill can write its own scoped tool receipts and private audit segment. The network model adapters check the compartment before contacting an inference service. These checks also apply to restored workers.

Host-level CPU and memory statistics, process profiles, reverse-proxy access logs and sidecar exporters observe their own infrastructure. Use a dedicated drill deployment and separate infrastructure log routes when these signals also require physical separation.

Each participating service reads an atomic DEFCON snapshot. Shared deployments publish leased observations to Valkey. An atomic update selects the effective level and records a revision. Pub/Sub wakes peers and polling repairs a missed notification. Synthetic fault evidence is excluded from live observations. Operators can pin a level or resume automatic control. Fresh shared control state starts at manual level 3, and failure to reach the authoritative register after startup fences a replica locally. [Controller](../../pkg/resilience/defcon) · [Service integration](../../pkg/resilience/host)

| Effective level | Behavior |
| --- | --- |
| 0 · Normal | All authorized features run under their configured budgets. |
| 1 · Shed luxury | Pause background maintenance and evolution work at safe boundaries. Shed speculative preparation, optional prefetch and trace-content capture. |
| 2 · Core survival | Route eligible work to the configured economy role, cap new swarms at two children, use lexical memory recall and degrade slow BFF cards while text continues. Defer noncritical proactive cron slots. |
| 3 · Safe readonly | Reject new write runs, mutations and sandbox allocations with a typed capacity error and retry guidance. Preserve authorized history, canvas and artifact reads. |

## Acceptance

The local scorecard drives synthetic conversations and checks the recorder against independent HTTP, gRPC and callback detectors. It also exercises taint persistence, bounded resource use and a cascading brownout using finite fixtures. Database-backed tests exercise immutable provenance, queue fencing and retirement. A concurrent gateway test mixes ordinary and faulted synthetic requests. Cross-compilation covers target builds; native CI or a native runner is needed to exercise OS-specific behavior. [Scorecard](../../eval/drills) · [Incident runbook](../RUNBOOK_INCIDENT_AND_DEGRADATION.md)
