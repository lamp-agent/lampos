# lamp package dependency graph

This inventory uses all Go source files in the module, including platform-specific and build-tagged files. Each production edge joins two local packages. Standard-library and third-party imports are outside this table. The test coverage column records the presence of Go test sources in that directory.

Regenerate with `go test -count=1 -run '^TestPackageBoundaries$' ./internal/archtest -args -update-package-graph`. The same test checks the committed inventory on an ordinary run.

## Deployment commands

The closure includes the entry point itself and the union of dependencies across supported targets.

| Command | Direct local dependencies | Reachable local packages |
| --- | ---: | ---: |
| `lamp-app` | 6 | 31 |
| `lamp-computerd` | 6 | 41 |
| `lamp-edge` | 8 | 23 |
| `lamp-eval` | 20 | 126 |
| `lamp-evolved` | 5 | 120 |
| `lamp-gateway` | 1 | 110 |
| `lamp-guest-relay` | 3 | 16 |
| `lamp-guestd` | 3 | 24 |
| `lamp-mcp-worker` | 3 | 12 |
| `lamp-realtime` | 1 | 110 |
| `lamp-runtime` | 1 | 110 |
| `lamp-scheduler` | 1 | 35 |
| `lampd` | 4 | 131 |

The 13 deployment commands collectively reach 164 production package directories.

## Standalone tools and test support

- `deploy/identity`
- `deploy/tests/phase3_bundle`
- `deploy/tests/phase7_client`
- `internal/buildtool`

The test-only fixture `internal/streamtest` is consumed by package tests.

The test-only fixture `harness/store/internal/storetest` is consumed by package tests.

## Test-only package directories

`computer/images`, `deploy/tests/phase8`, `internal/archtest`, `internal/browserflowtest`, `internal/e2e`, `internal/verif`.

## Direct production edges

170 production packages and 901 distinct internal edges. A dash denotes an empty dependency set.

| Package | Go tests | Direct local imports |
| --- | --- | --- |
| `api` | yes | — |
| `api/browserflow` | yes | `api/skillbundle` |
| `api/canvas` | no | `api` |
| `api/edge` | yes | `api`, `api/rewind` |
| `api/evaltrace` | no | — |
| `api/evolution` | yes | `api`, `api/browserflow` |
| `api/evolution/controlrpc` | yes | `api`, `api/evolution` |
| `api/faultwire` | no | — |
| `api/hands` | yes | `api`, `api/browserflow`, `api/skillbundle` |
| `api/interop` | yes | — |
| `api/netpolicy` | no | — |
| `api/outbox` | no | `api/traffic` |
| `api/ownerkeys` | yes | `api`, `api/traffic` |
| `api/pulse` | yes | `api` |
| `api/pulse/client` | no | `api`, `api/pulse` |
| `api/redaction` | no | — |
| `api/rewind` | no | `api` |
| `api/s3` | yes | — |
| `api/skillbundle` | yes | — |
| `api/specialists` | yes | — |
| `api/sse` | yes | — |
| `api/traffic` | yes | `api` |
| `app` | yes | `api`, `api/canvas`, `api/ownerkeys`, `api/redaction`, `api/sse`, `api/traffic`, `app/enrichers`, `app/stream`, `pkg/admission`, `pkg/fault`, `pkg/pgpool`, `pkg/plugin`, `pkg/resilience`, `pkg/resilience/defcon`, `pkg/stream`, `pkg/telemetry` |
| `app/enrichers` | yes | `api`, `api/canvas`, `api/traffic`, `app/stream`, `pkg/plugin`, `pkg/plugin/extension`, `pkg/resilience/chaos`, `pkg/resilience/defcon`, `pkg/telemetry` |
| `app/stream` | yes | — |
| `benchmarks/adapters/gaia` | yes | `api`, `eval` |
| `benchmarks/adapters/longmemeval` | yes | `api`, `eval` |
| `benchmarks/adapters/osworld` | yes | `api`, `api/hands`, `eval`, `eval/graders` |
| `benchmarks/adapters/swebench` | yes | `api`, `api/hands`, `eval` |
| `benchmarks/adapters/taubench` | yes | `eval` |
| `benchmarks/lamp-personal-bench` | yes | `eval` |
| `benchmarks/specialists` | yes | — |
| `cmd/lamp-app` | yes | `app`, `pkg/identity`, `pkg/lifecycle`, `pkg/resilience/defcon`, `pkg/resilience/host`, `pkg/telemetry` |
| `cmd/lamp-computerd` | yes | `computer/cluster`, `computer/hands`, `pkg/lifecycle`, `pkg/resilience/defcon`, `pkg/resilience/host`, `pkg/telemetry` |
| `cmd/lamp-edge` | yes | `api`, `api/edge`, `computer/edge/exec`, `computer/edge/transport`, `computer/edge/workspace`, `pkg/identity`, `pkg/lifecycle`, `pkg/telemetry` |
| `cmd/lamp-eval` | yes | `api`, `api/hands`, `api/specialists`, `benchmarks/adapters/gaia`, `benchmarks/adapters/longmemeval`, `benchmarks/adapters/osworld`, `benchmarks/adapters/swebench`, `benchmarks/adapters/taubench`, `benchmarks/lamp-personal-bench`, `benchmarks/specialists`, `computer/hands`, `eval`, `eval/graders`, `eval/replay`, `eval/runner`, `eval/storage`, `internal/evalhost`, `pkg/lifecycle`, `pkg/telemetry`, `providers` |
| `cmd/lamp-evolved` | no | `api/evolution/controlrpc`, `internal/evolved`, `pkg/identity`, `pkg/lifecycle`, `pkg/telemetry` |
| `cmd/lamp-gateway` | no | `internal/host/gateway` |
| `cmd/lamp-guest-relay` | no | `computer/security/egress`, `pkg/lifecycle`, `pkg/telemetry` |
| `cmd/lamp-guestd` | no | `computer/guestd`, `pkg/lifecycle`, `pkg/telemetry` |
| `cmd/lamp-mcp-worker` | yes | `pkg/fault`, `pkg/lifecycle`, `pkg/telemetry` |
| `cmd/lamp-realtime` | no | `internal/host/realtime` |
| `cmd/lamp-runtime` | no | `internal/host/runtime` |
| `cmd/lamp-scheduler` | no | `scheduler` |
| `cmd/lampd` | yes | `app`, `computer/hands`, `internal/evolved`, `internal/host/allinone` |
| `computer/cluster` | yes | `api`, `api/hands`, `api/s3`, `computer/drivers`, `computer/drivers/dockerdev`, `computer/drivers/firecracker`, `computer/drivers/mock`, `computer/guestd`, `computer/hands`, `computer/internal/pressure`, `computer/lifecycle`, `computer/node`, `computer/scheduler`, `computer/security`, `computer/security/egress`, `computer/skillcache`, `computer/snapshot`, `pkg/lifecycle`, `pkg/pgpool`, `pkg/plugin`, `pkg/telemetry` |
| `computer/drivers` | yes | `api`, `computer/security`, `pkg/plugin` |
| `computer/drivers/dockerdev` | yes | `api`, `computer/drivers`, `computer/guestd`, `computer/security`, `computer/security/egress`, `computer/snapshot` |
| `computer/drivers/firecracker` | yes | `api`, `computer/drivers`, `computer/guestd`, `computer/security`, `computer/security/egress`, `computer/snapshot` |
| `computer/drivers/mock` | yes | `api`, `computer/drivers`, `computer/guestd`, `computer/snapshot` |
| `computer/edge/exec` | yes | `api`, `api/edge` |
| `computer/edge/routing` | yes | `api`, `api/edge`, `api/traffic`, `computer/edge/transport`, `pkg/plugin` |
| `computer/edge/transport` | yes | `api`, `api/edge`, `pkg/lifecycle`, `pkg/telemetry` |
| `computer/edge/workspace` | yes | `api`, `api/edge`, `api/rewind`, `computer/security`, `computer/snapshot/shadow`, `pkg/identity`, `pkg/telemetry` |
| `computer/guestd` | yes | `api`, `api/browserflow`, `api/hands`, `api/skillbundle`, `computer/guestd/recorder`, `computer/security`, `computer/snapshot`, `computer/snapshot/shadow`, `pkg/lifecycle`, `pkg/telemetry` |
| `computer/guestd/recorder` | yes | `api`, `api/browserflow`, `api/hands` |
| `computer/hands` | yes | `api`, `api/browserflow`, `api/hands`, `api/s3`, `api/skillbundle`, `api/traffic`, `computer/guestd`, `computer/internal/pressure`, `computer/skillcache`, `computer/snapshot/shadow`, `pkg/admission`, `pkg/fault`, `pkg/identity`, `pkg/plugin`, `pkg/resilience/defcon`, `pkg/telemetry` |
| `computer/internal/pressure` | yes | — |
| `computer/lifecycle` | yes | `api`, `api/hands`, `api/traffic`, `computer/drivers`, `computer/scheduler`, `computer/security`, `computer/snapshot`, `pkg/resilience/defcon`, `pkg/telemetry` |
| `computer/node` | yes | `api`, `api/hands`, `api/skillbundle`, `computer/drivers`, `computer/guestd`, `computer/lifecycle`, `computer/scheduler`, `computer/security`, `computer/skillcache`, `computer/snapshot`, `pkg/fault`, `pkg/resilience/defcon`, `pkg/telemetry` |
| `computer/scheduler` | yes | `api`, `api/traffic`, `pkg/fault`, `pkg/resilience/defcon` |
| `computer/security` | yes | `api`, `pkg/admission` |
| `computer/security/egress` | yes | `computer/security`, `pkg/telemetry` |
| `computer/skillcache` | yes | `api`, `api/s3`, `api/skillbundle`, `pkg/fault` |
| `computer/snapshot` | yes | `api`, `api/ownerkeys`, `api/s3` |
| `computer/snapshot/shadow` | yes | `api`, `api/edge` |
| `deploy/identity` | yes | `api/traffic`, `pkg/identity` |
| `deploy/tests/phase3_bundle` | no | `api/skillbundle`, `harness/skills/bundler` |
| `deploy/tests/phase7_client` | yes | `api`, `api/hands`, `api/s3`, `api/skillbundle`, `harness/skills/bundler`, `pkg/identity` |
| `eval` | yes | `api`, `api/canvas`, `api/hands`, `providers` |
| `eval/drills` | yes | — |
| `eval/graders` | yes | `api`, `api/evolution`, `api/hands`, `api/redaction`, `eval`, `eval/replay`, `providers` |
| `eval/harvester` | yes | `api`, `api/evaltrace`, `api/redaction`, `api/traffic`, `eval` |
| `eval/replay` | yes | `api`, `eval`, `eval/harvester`, `providers` |
| `eval/runner` | yes | `api`, `eval`, `eval/replay`, `pkg/telemetry` |
| `eval/storage` | yes | `api`, `eval` |
| `evolution/arena` | yes | `api`, `api/evolution`, `benchmarks/lamp-personal-bench`, `eval`, `eval/graders`, `eval/runner` |
| `evolution/crystallizer` | yes | `api`, `api/browserflow`, `api/skillbundle`, `eval/harvester`, `harness/skills/bundler`, `providers` |
| `evolution/miner` | yes | `api`, `api/evolution`, `eval` |
| `evolution/mutator` | yes | `api`, `api/evolution`, `api/skillbundle`, `eval/harvester`, `harness/skills/bundler`, `providers` |
| `evolution/pipeline` | yes | `api`, `api/evolution`, `eval`, `evolution/arena`, `evolution/miner` |
| `evolution/rollout` | yes | `api`, `api/evolution` |
| `evolution/storage` | yes | `api`, `api/browserflow`, `api/evolution`, `api/evolution/controlrpc`, `api/specialists`, `evolution/arena`, `evolution/mutator`, `evolution/rollout`, `evolution/workflow` |
| `evolution/workflow` | yes | `api`, `api/browserflow`, `api/evolution`, `api/skillbundle`, `eval`, `evolution/crystallizer` |
| `gateway` | yes | `api`, `api/browserflow`, `api/canvas`, `api/edge`, `api/evaltrace`, `api/evolution`, `api/evolution/controlrpc`, `api/faultwire`, `api/hands`, `api/interop`, `api/outbox`, `api/ownerkeys`, `api/pulse`, `api/pulse/client`, `api/redaction`, `api/rewind`, `api/s3`, `api/skillbundle`, `api/specialists`, `api/sse`, `api/traffic`, `computer/edge/routing`, `computer/edge/transport`, `eval`, `eval/graders`, `eval/harvester`, `eval/replay`, `eval/runner`, `eval/storage`, `gateway/agenteval`, `gateway/authn`, `gateway/calls`, `gateway/channels`, `gateway/connectors`, `gateway/edgeregistry`, `gateway/internalrpc`, `gateway/interop`, `gateway/interop/a2a`, `gateway/interop/mcp`, `gateway/preview`, `gateway/speculative`, `harness`, `harness/artifacts`, `harness/catalog`, `harness/codemode`, `harness/engine`, `harness/memory`, `harness/middleware`, `harness/quota`, `harness/registry`, `harness/rewind`, `harness/security/ifc`, `harness/skills`, `harness/store`, `harness/store/contracts`, `harness/tools`, `harness/tools/media`, `harness/tools/remote`, `pkg/admission`, `pkg/boundary`, `pkg/compliance`, `pkg/crypto/envelope`, `pkg/fault`, `pkg/identity`, `pkg/lifecycle`, `pkg/outbox`, `pkg/pgpool`, `pkg/plugin`, `pkg/plugin/extension`, `pkg/plugin/extension/store`, `pkg/resilience`, `pkg/resilience/chaos`, `pkg/resilience/defcon`, `pkg/resilience/host`, `pkg/stream`, `pkg/telemetry`, `providers`, `providers/mediagen`, `providers/search`, `realtime`, `scheduler` |
| `gateway/agenteval` | yes | `api`, `api/canvas`, `api/evaltrace`, `api/evolution`, `api/netpolicy`, `computer/security`, `eval`, `eval/harvester`, `eval/replay`, `gateway/connectors`, `gateway/internalrpc`, `harness`, `harness/artifacts`, `harness/engine`, `harness/plan`, `harness/quota`, `harness/registry`, `harness/security/ifc`, `harness/skills`, `harness/store`, `harness/store/contracts`, `harness/tools`, `pkg/identity`, `pkg/lifecycle`, `pkg/pgpool`, `pkg/plugin`, `providers` |
| `gateway/authn` | yes | `api`, `api/traffic`, `harness`, `harness/store`, `pkg/identity`, `pkg/resilience/defcon` |
| `gateway/calls` | yes | `api`, `gateway/internalrpc`, `harness`, `harness/artifacts`, `harness/engine`, `harness/memory`, `harness/registry`, `harness/store/contracts`, `pkg/admission`, `pkg/fault`, `pkg/telemetry`, `providers`, `realtime` |
| `gateway/channels` | yes | `api` |
| `gateway/connectors` | yes | `api`, `api/ownerkeys`, `api/pulse`, `api/sse`, `api/traffic`, `computer/security`, `computer/security/egress`, `gateway/authn`, `gateway/channels`, `gateway/internalrpc`, `gateway/speculative`, `harness`, `harness/mcp`, `harness/registry`, `harness/security/ifc`, `harness/speculative`, `harness/store/contracts`, `harness/tools`, `harness/tools/vault`, `pkg/crypto/envelope`, `pkg/identity`, `pkg/plugin`, `pkg/resilience/defcon`, `pkg/telemetry`, `providers`, `providers/search`, `scheduler/adapters` |
| `gateway/edgeregistry` | yes | `api`, `api/edge`, `harness` |
| `gateway/internalrpc` | yes | `api`, `pkg/fault`, `pkg/identity`, `pkg/telemetry` |
| `gateway/interop` | no | `api`, `api/interop` |
| `gateway/interop/a2a` | yes | `api`, `api/sse`, `gateway/interop` |
| `gateway/interop/mcp` | yes | `api`, `api/interop`, `api/sse`, `gateway/interop` |
| `gateway/preview` | yes | `pkg/admission`, `pkg/fault`, `pkg/identity` |
| `gateway/speculative` | yes | `api`, `api/ownerkeys`, `pkg/telemetry` |
| `harness` | yes | `api`, `api/browserflow`, `providers` |
| `harness/artifacts` | yes | `api`, `api/ownerkeys`, `api/traffic`, `harness`, `pkg/resilience/chaos`, `providers` |
| `harness/builtins` | yes | `api`, `api/canvas`, `harness/canvas`, `harness/plan`, `providers` |
| `harness/canvas` | yes | `api`, `api/canvas` |
| `harness/catalog` | yes | `api`, `harness/catalog/builtins`, `harness/skills/bundler` |
| `harness/catalog/builtins` | no | `api` |
| `harness/codemode` | yes | — |
| `harness/compaction` | yes | `api`, `harness/security/ifc`, `providers` |
| `harness/durable` | yes | `api`, `api/traffic`, `harness/store`, `pkg/fault`, `pkg/resilience/defcon`, `pkg/telemetry` |
| `harness/engine` | yes | `api`, `api/browserflow`, `api/canvas`, `api/edge`, `api/evaltrace`, `api/hands`, `api/ownerkeys`, `api/pulse`, `api/redaction`, `api/rewind`, `api/skillbundle`, `api/traffic`, `harness`, `harness/artifacts`, `harness/builtins`, `harness/codemode`, `harness/compaction`, `harness/durable`, `harness/memory`, `harness/middleware`, `harness/plan`, `harness/quota`, `harness/registry`, `harness/security/ifc`, `harness/skills`, `harness/speculative`, `harness/store`, `harness/swarm`, `harness/tools`, `harness/tools/media`, `pkg/boundary`, `pkg/fault`, `pkg/plugin`, `pkg/plugin/extension`, `pkg/resilience`, `pkg/resilience/chaos`, `pkg/resilience/defcon`, `pkg/telemetry`, `providers` |
| `harness/mcp` | yes | `api`, `harness/tools`, `pkg/telemetry`, `providers` |
| `harness/memory` | yes | `api`, `harness`, `pkg/resilience/defcon`, `pkg/telemetry`, `providers` |
| `harness/middleware` | yes | `api`, `api/traffic`, `pkg/plugin`, `providers` |
| `harness/plan` | yes | `api` |
| `harness/quota` | yes | `api`, `api/ownerkeys`, `api/traffic` |
| `harness/registry` | yes | `api`, `api/skillbundle`, `api/specialists`, `harness/catalog`, `harness/quota`, `harness/security/ifc`, `harness/skills/bundler`, `harness/tools`, `providers` |
| `harness/rewind` | no | `api`, `api/hands`, `api/rewind` |
| `harness/security/ifc` | yes | `api`, `pkg/telemetry`, `providers` |
| `harness/skills` | yes | `api`, `api/browserflow`, `api/hands`, `api/skillbundle`, `harness/skills/bundler`, `providers` |
| `harness/skills/bundler` | yes | `api`, `api/skillbundle` |
| `harness/speculative` | yes | `api`, `harness/security/ifc`, `pkg/telemetry` |
| `harness/store` | yes | `api`, `api/canvas`, `api/ownerkeys`, `api/traffic`, `harness`, `harness/registry`, `harness/security/ifc`, `harness/store/admission`, `harness/store/contracts`, `harness/store/memstore`, `harness/store/pgstore`, `pkg/fault`, `pkg/resilience/chaos`, `pkg/telemetry`, `providers` |
| `harness/store/admission` | yes | `api`, `harness/store/contracts`, `pkg/telemetry` |
| `harness/store/contracts` | yes | `api`, `api/browserflow`, `api/canvas`, `api/hands`, `api/rewind`, `api/traffic`, `harness`, `harness/canvas`, `harness/plan`, `harness/registry`, `harness/security/ifc`, `harness/tools`, `pkg/fault`, `pkg/runqueue`, `providers` |
| `harness/store/internal/storetest` | no | `api`, `api/traffic`, `harness`, `harness/registry`, `harness/security/ifc`, `harness/store/contracts`, `pkg/telemetry` |
| `harness/store/memstore` | yes | `api`, `api/canvas`, `api/edge`, `api/outbox`, `api/rewind`, `api/traffic`, `harness`, `harness/memory`, `harness/plan`, `harness/registry`, `harness/security/ifc`, `harness/store/contracts`, `pkg/resilience/defcon`, `pkg/telemetry` |
| `harness/store/pgstore` | yes | `api`, `api/browserflow`, `api/canvas`, `api/rewind`, `api/traffic`, `harness`, `harness/artifacts`, `harness/memory`, `harness/plan`, `harness/registry`, `harness/security/ifc`, `harness/store/contracts`, `pkg/resilience/defcon`, `pkg/runqueue`, `pkg/telemetry` |
| `harness/swarm` | yes | `api` |
| `harness/tools` | yes | `api`, `api/hands`, `pkg/boundary`, `pkg/plugin`, `pkg/plugin/extension`, `providers` |
| `harness/tools/media` | yes | `api`, `harness`, `harness/artifacts`, `providers`, `providers/mediagen` |
| `harness/tools/remote` | yes | `api`, `pkg/fault`, `pkg/resilience/defcon` |
| `harness/tools/vault` | no | `api` |
| `internal/buildtool` | no | — |
| `internal/evalhost` | yes | `api`, `api/canvas`, `api/hands`, `api/outbox`, `api/pulse`, `api/rewind`, `api/traffic`, `benchmarks/specialists`, `eval`, `eval/drills`, `eval/replay`, `gateway`, `harness`, `harness/artifacts`, `harness/codemode`, `harness/engine`, `harness/memory`, `harness/plan`, `harness/quota`, `harness/registry`, `harness/rewind`, `harness/security/ifc`, `harness/skills`, `harness/store`, `harness/swarm`, `harness/tools/media`, `internal/evalhost/drillfixture`, `pkg/boundary`, `pkg/identity`, `pkg/lifecycle`, `pkg/outbox`, `pkg/resilience/chaos`, `pkg/resilience/defcon`, `pkg/stream`, `pkg/telemetry`, `providers`, `providers/mediagen`, `scheduler` |
| `internal/evalhost/drillfixture` | no | `api`, `harness`, `harness/tools/remote` |
| `internal/evolved` | yes | `api`, `api/evolution`, `api/s3`, `api/skillbundle`, `api/specialists`, `benchmarks/specialists`, `eval`, `evolution/arena`, `evolution/crystallizer`, `evolution/miner`, `evolution/mutator`, `evolution/pipeline`, `evolution/storage`, `evolution/workflow`, `gateway`, `harness/registry`, `harness/store`, `pkg/lifecycle`, `pkg/pgpool`, `pkg/resilience/defcon`, `pkg/resilience/host`, `providers` |
| `internal/host/allinone` | no | `gateway` |
| `internal/host/gateway` | no | `gateway` |
| `internal/host/realtime` | no | `gateway` |
| `internal/host/runtime` | no | `gateway` |
| `internal/streamtest` | no | — |
| `pkg/admission` | yes | `api`, `api/netpolicy`, `pkg/fault` |
| `pkg/boundary` | yes | `api` |
| `pkg/compliance` | yes | `api`, `api/hands`, `api/ownerkeys`, `api/s3`, `api/traffic`, `pkg/identity` |
| `pkg/crypto/envelope` | yes | — |
| `pkg/fault` | yes | `api`, `api/faultwire` |
| `pkg/identity` | yes | `api`, `api/edge`, `api/hands`, `api/skillbundle`, `api/traffic` |
| `pkg/lifecycle` | yes | `api/faultwire`, `api/sse` |
| `pkg/outbox` | yes | `api`, `api/netpolicy`, `api/outbox`, `api/traffic`, `pkg/crypto/envelope`, `pkg/resilience/defcon`, `pkg/telemetry` |
| `pkg/pgpool` | yes | — |
| `pkg/plugin` | yes | `api`, `api/redaction`, `pkg/telemetry` |
| `pkg/plugin/extension` | yes | `api` |
| `pkg/plugin/extension/store` | yes | `api`, `pkg/plugin`, `pkg/plugin/extension` |
| `pkg/resilience` | yes | `api`, `api/traffic`, `pkg/resilience/chaos`, `pkg/resilience/defcon` |
| `pkg/resilience/chaos` | yes | `api`, `api/traffic`, `pkg/fault`, `pkg/identity` |
| `pkg/resilience/defcon` | yes | `api`, `api/traffic`, `pkg/fault` |
| `pkg/resilience/defcon/cluster` | yes | `pkg/resilience/defcon` |
| `pkg/resilience/host` | yes | `pkg/resilience/defcon`, `pkg/resilience/defcon/cluster`, `pkg/telemetry` |
| `pkg/runqueue` | no | `api` |
| `pkg/stream` | yes | — |
| `pkg/telemetry` | yes | `api`, `api/browserflow`, `api/redaction`, `api/traffic`, `pkg/fault`, `pkg/resilience/defcon` |
| `providers` | yes | `api`, `api/traffic`, `pkg/fault`, `pkg/plugin`, `pkg/resilience/chaos`, `pkg/resilience/defcon`, `pkg/telemetry`, `providers/anthropic`, `providers/gemini`, `providers/internal/model`, `providers/openai`, `providers/realtime` |
| `providers/anthropic` | yes | `api`, `api/sse`, `pkg/fault`, `providers/internal/model` |
| `providers/gemini` | yes | `api`, `api/sse`, `pkg/fault`, `pkg/telemetry`, `providers/internal/model` |
| `providers/internal/model` | yes | `api`, `api/traffic`, `pkg/boundary`, `pkg/lifecycle`, `pkg/telemetry` |
| `providers/mediagen` | yes | `api`, `api/netpolicy`, `pkg/boundary`, `pkg/fault`, `pkg/plugin`, `pkg/telemetry`, `providers`, `providers/internal/model` |
| `providers/openai` | yes | `api`, `api/sse`, `pkg/boundary`, `pkg/fault`, `pkg/telemetry`, `providers/internal/model` |
| `providers/realtime` | yes | `api`, `pkg/telemetry`, `providers/internal/model`, `providers/openai` |
| `providers/search` | yes | `api`, `pkg/fault`, `pkg/plugin`, `providers`, `providers/internal/model` |
| `realtime` | yes | `api`, `api/ownerkeys`, `api/traffic`, `pkg/boundary`, `providers` |
| `scheduler` | yes | `api`, `api/hands`, `api/pulse`, `api/s3`, `api/traffic`, `pkg/compliance`, `pkg/identity`, `pkg/lifecycle`, `pkg/outbox`, `pkg/pgpool`, `pkg/plugin`, `pkg/plugin/extension`, `pkg/plugin/extension/store`, `pkg/resilience/defcon`, `pkg/resilience/host`, `pkg/runqueue`, `pkg/telemetry`, `scheduler/adapters`, `scheduler/rpc` |
| `scheduler/adapters` | yes | `api`, `pkg/fault`, `pkg/plugin`, `pkg/plugin/extension` |
| `scheduler/rpc` | yes | `api`, `api/pulse`, `api/pulse/client`, `pkg/fault`, `pkg/identity` |
