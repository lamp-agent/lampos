.PHONY: build test lint infra-up infra-down run-gateway run-scheduler run-lampd
build:
	go build ./...
test:
	go test -race ./...
lint:
	go vet ./...
	go test ./internal/archtest
# Compose expands required variables before filtering to the isolated Jaeger service.
.PHONY: infra-tracing-up infra-tracing-stop
infra-tracing-up infra-tracing-stop: export LAMP_POSTGRES_PASSWORD ?= unused
infra-tracing-up infra-tracing-stop: export LAMP_MINIO_USER ?= unused
infra-tracing-up infra-tracing-stop: export LAMP_MINIO_PASSWORD ?= unused
infra-tracing-up:
	docker compose -f deploy/docker-compose.infra.yml --profile tracing up -d --no-deps jaeger
infra-tracing-stop:
	docker compose -f deploy/docker-compose.infra.yml --profile tracing stop jaeger

infra-up:
	docker compose -f deploy/docker-compose.infra.yml up -d
infra-down:
	docker compose -f deploy/docker-compose.infra.yml down
run-gateway:
	go run ./cmd/lamp-gateway --config deploy/configs/lamp.production.example.yaml
run-scheduler:
	go run ./cmd/lamp-scheduler --config deploy/configs/lamp.scheduler.yaml

run-lampd:
	go run ./cmd/lampd --config deploy/configs/lamp.loopback.yaml --roles=all

.PHONY: build-all eval-smoke run-evolved evolution-e2e
.PHONY: golden-paths
golden-paths:
	go test -race -count=1 -timeout=30m -v ./internal/e2e

run-evolved:
	go run ./cmd/lamp-evolved --config deploy/configs/lamp.dev.yaml

build-all:
	go build -o ./bin/ ./cmd/...

eval-smoke:
	go run ./internal/buildtool eval-smoke

.PHONY: long-horizon
long-horizon:
	go test -count=1 -timeout 15m -v -run '^Test(LongHorizon|DispatchComparison)$$' ./internal/evalhost
	go test -count=1 -v -run '^TestPlan(ReceiptBatchCorrelation|RepairAcrossTakeover)$$' ./harness/engine

evolution-e2e:
	python3 deploy/tests/phase19_evolution.py

.PHONY: platform-e2e
platform-e2e:
	python3 deploy/tests/creator_platform.py

.PHONY: order-ledger-e2e
order-ledger-e2e:
	python3 -B -m unittest discover -s examples/order-ledger
	python3 -B deploy/tests/order_ledger.py

.PHONY: browser-workflow-e2e
browser-workflow-e2e:
	@test "$$(uname -s)" = Linux && test "$$(id -u)" = 0 || { echo 'Use an isolated Linux guest as root for this fixture.' >&2; exit 1; }
	@test -n "$$LAMP_TEST_POSTGRES_DSN" && test -x "$$LAMP_TEST_GUEST_CHROMIUM" || { echo 'Set LAMP_TEST_POSTGRES_DSN and LAMP_TEST_GUEST_CHROMIUM.' >&2; exit 1; }
	go test -race -count=1 -v -run '^TestBrowserWorkflowRecovery$$' ./internal/browserflowtest

.PHONY: interop-e2e
interop-e2e:
	@test -n "$$LAMP_TEST_POSTGRES_DSN" && test -n "$$LAMP_TEST_VALKEY_ADDR" && test -n "$$LAMP_TEST_S3_ENDPOINT" && test -n "$$LAMP_TEST_S3_BUCKET" && test -n "$$LAMP_TEST_S3_ACCESS_KEY" && test -n "$$LAMP_TEST_S3_SECRET_KEY" || { echo 'Configure disposable PostgreSQL, Valkey and S3 test services as described in ADR 0024.' >&2; exit 1; }
	go test -race -count=1 ./gateway/interop/... ./api/interop ./pkg/outbox ./harness/quota
	go test -race -count=1 -p 1 -v -run '^TestInterop' ./gateway ./harness/engine

.PHONY: cross-build
cross-build:
	go run ./internal/buildtool cross-build

.PHONY: plugin-e2e
plugin-e2e:
	go test -race -count=1 ./pkg/plugin/... ./harness/middleware ./scheduler/adapters ./app/enrichers ./internal/archtest
	go test -race -count=1 -run 'Plugin|Middleware|CompiledToolPack|AppInventory|RuntimeEnricher|TriggerAdapterHotInstall|SchedulerPublishesTriggerHealth|BusinessTriggerUsesOnlyCurrentApplicationPackage' ./gateway ./internal/evalhost ./app ./cmd/lamp-app ./harness/engine ./scheduler ./providers/... ./computer/...

.PHONY: observability-e2e
observability-e2e:
	@test -n "$$LAMP_TEST_POSTGRES_DSN" || { echo 'Supply a disposable PostgreSQL database with the current schema.' >&2; exit 1; }
	go test -race -count=1 -p 1 -v ./pkg/telemetry ./api/redaction ./internal/archtest
	go test -race -count=1 -p 1 -v -run 'Phase27|Waterfall|MissionAppIngress|TraceTreeRequires|AnalyzeSwarm|SwarmBarrier|RecursiveUsageReceipts|CostAnomaly|RunUsage|TraceEnvelope|RunTraceAcrossClaims|TraceScriptReplay|ComputerClaimPinsOnceAcrossToolSteps|ScopedToolResultAndArtifactMismatch|WebToolSSRF|ErasureSchedulerClaimsDurableJob' ./gateway ./gateway/interop/mcp ./harness/store ./harness/engine ./app/enrichers ./scheduler

.PHONY: production-e2e
production-e2e:
	@test -n "$$LAMP_TEST_POSTGRES_DSN" && test -n "$$LAMP_TEST_VALKEY_ADDR" && test -n "$$LAMP_TEST_S3_ENDPOINT" && test -n "$$LAMP_TEST_S3_BUCKET" && test -n "$$LAMP_TEST_S3_ACCESS_KEY" && test -n "$$LAMP_TEST_S3_SECRET_KEY" || { echo 'Supply disposable PostgreSQL, Valkey and S3 fixtures as described in ADR 0026.' >&2; exit 1; }
	go test -race -count=1 -p 1 -v ./internal/archtest ./pkg/lifecycle ./pkg/stream ./pkg/crypto/envelope ./pkg/identity ./pkg/compliance
	go test -race -count=1 -p 1 -v -run 'PoolTransactions|Erasure|PurgeSQL|PersonalComputerRegion|Envelope|EncryptedWebhook|SSEStalled|FirstToken|CircuitSliding|NoFailover|ValkeyDisconnect|FallbackLimits|AdvisoryLiveness|ValkeyAdvisory|DrainProbes|DrainDeadline|HTTPProbesWhileStepDrains' ./pkg/pgpool ./pkg/outbox ./providers ./harness/store ./harness/durable ./computer/scheduler ./computer/cluster ./computer/hands ./scheduler ./app ./gateway

.PHONY: specialists-e2e specialists-primary-e2e
specialists-e2e: specialists-primary-e2e
specialists-primary-e2e:
	@test -n "$$LAMP_TEST_ARENA_SEPARATE_DSN" && test -n "$$LAMP_TEST_POSTGRES_DSN" && test -n "$$LAMP_TEST_VALKEY_ADDR" && test -n "$$LAMP_TEST_S3_ENDPOINT" && test -n "$$LAMP_TEST_S3_BUCKET" && test -n "$$LAMP_TEST_S3_ACCESS_KEY" && test -n "$$LAMP_TEST_S3_SECRET_KEY" || { echo 'Configure a disposable PostgreSQL primary with the current schema, a separate evaluation database, Valkey and S3 for specialist verification.' >&2; exit 1; }
	go run ./cmd/lamp-eval specialists --baseline-check
	go test -race -count=1 ./benchmarks/specialists ./harness/catalog ./harness/registry
	go test -race -count=1 -p 1 -v -run 'Phase28|Specialist|SystemDelegation|PlatformDelegation|PlatformRelease' ./gateway ./internal/evalhost ./harness/store ./harness/engine ./cmd/lamp-eval ./internal/evolved ./evolution/...

.PHONY: planes-fuzz
# Each target gets its own bounded mutation run. Unit and race tests also
# replay the checked-in fuzz seeds through the ordinary go test command.
FUZZ_TIME ?= 10s
planes-fuzz:
	go test ./internal/verif -run '^$$' -fuzz '^FuzzModelOutputCodec$$' -fuzztime=$(FUZZ_TIME)
	go test ./internal/verif -run '^$$' -fuzz '^FuzzLampTagStream$$' -fuzztime=$(FUZZ_TIME)
	go test ./internal/verif -run '^$$' -fuzz '^FuzzInspectAndSanitize$$' -fuzztime=$(FUZZ_TIME)

.PHONY: resilience-e2e
resilience-e2e:
	@test -n "$$LAMP_TEST_POSTGRES_DSN" && test -n "$$LAMP_TEST_VALKEY_ADDR" && test -n "$$LAMP_TEST_S3_ENDPOINT" && test -n "$$LAMP_TEST_S3_REGION" && test -n "$$LAMP_TEST_S3_BUCKET" && test -n "$$LAMP_TEST_S3_ACCESS_KEY" && test -n "$$LAMP_TEST_S3_SECRET_KEY" || { echo 'Configure disposable PostgreSQL, Valkey and S3 services as described in docs/RUNBOOK_INCIDENT_AND_DEGRADATION.md.' >&2; exit 1; }
	go run ./cmd/lamp-eval drill --format json
	go test -race -count=1 -p 1 ./pkg/resilience/... ./api/traffic ./eval/drills ./internal/archtest
	go test -race -count=1 -p 1 -run 'Drill|Defcon|DEFCON|Shadow|Chaos' ./cmd/lamp-eval ./internal/evalhost ./gateway ./pkg/outbox ./pkg/identity ./providers ./app ./app/enrichers ./harness/engine ./harness/store ./harness/quota ./computer/hands ./scheduler
