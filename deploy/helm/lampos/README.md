# LampOS on Kubernetes

Use a chart from the same release as the four backend images and `lampos-web`.
Gateway, Runtime and Realtime share the `lampos` image. The chart selects
`--roles gateway`, `--roles harness` and `--roles realtime` respectively.
App, Scheduler and Evolved use `lampos-app`, `lampos-scheduler` and
`lampos-evolved`. Web resolves its BFF origin at runtime. Computer hosts
and Edge devices run separately.

## Before installation

1. Prepare an empty PostgreSQL 17 database with pgvector, or back up the
   existing database. Apply pending `deploy/postgres/migrations/*.up.sql` in
   lexical order using a migration administrator. See the
   [0045 upgrade guide](../../../docs/UPGRADE_0045.md) and the
   [checkpoint upgrade procedure](../../../docs/RUN_CHECKPOINTS.md) before
   mixing worker versions. The chart never changes the database.
   For [business event briefings](../../../docs/RUN_CHECKPOINTS.md#business-event-briefings)
   on a compatible schema, roll out v2-capable Runtime pods first, then
   Scheduler, then Gateway. A single Helm upgrade does not enforce that order.
2. Provide Valkey, an S3-compatible object store with an existing bucket,
   a TLS ingress controller and a private service network. Use the actual TLS
   host in `interop_public_origin`. Remove the example `realtime_public_url`
   to use the Gateway call proxy unless a dedicated public WSS route exists.
3. Create the namespace and `lampos-config` ConfigMap. Its `config.yaml` key
   is the shared Gateway, Runtime, Realtime and Evolved configuration based on
   [the production example](../../configs/lamp.production.example.yaml).
   Its separate `scheduler.yaml` key uses the
   [Scheduler schema](../../configs/lamp.scheduler.yaml). Configure model
   endpoints, tool policies and regions. Store only environment references
   for secrets. Service URLs are injected for the deployed release name.
4. Follow [workload provisioning](../../identity/README.md). Put the public
   `jwks.json` in ConfigMap `lampos-jwks`. Store the five private JSON keys
   named `gateway.json`, `runtime.json`, `realtime.json`, `scheduler.json`
   and `evolved.json` in Secret `lampos-signing-keys`. Pods mount only their
   own signing file. The BFF receives public keys only. Do not inject the
   equivalent signing environment variables as well.
5. Configure the six environment Secrets below. Use a secret manager and
   override the names through `secrets.byRole` if needed. Scope each principal
   and credential to its operations. Supply any additional environment
   references required by enabled features.

| Secret | Required configuration |
| --- | --- |
| `lampos-gateway-env` | Shared Valkey, call signing key, configured personal identity and object storage references, and PostgreSQL where required by enabled features |
| `lampos-runtime-env` | Shared PostgreSQL, Valkey, object storage, model credentials and a dedicated `LAMP_REASONING_KEYS` ring when using encrypted replay |
| `lampos-realtime-env` | Shared PostgreSQL, Valkey, object storage, matching call signing key, realtime provider and optional LiveKit credentials |
| `lampos-scheduler-env` | Shared PostgreSQL and Valkey, any stream signing or webhook delivery key references |
| `lampos-evolved-env` | Shared PostgreSQL, matching object storage and evaluation provider credentials |
| `lampos-app-env` | `LAMP_APP_POSTGRES_DSN` for the shared BFF journal, with permission to initialize the application schema |

PostgreSQL services use `LAMP_POSTGRES_DSN`. When using transaction pooling,
point `LAMP_POSTGRES_DIRECT_DSN` to the same writable primary for session
locks and listeners. Valkey uses `LAMP_VALKEY_URL`. Gateway and Realtime
share `LAMP_CALL_SIGNING_KEY`. Use separate credential-wrapping and private
replay keys. Choose database pool budgets for the maximum replica count.

For evolution on suites with tool fixtures, set
`durable.tool_continuation_mode` in the shared `lampos-config` ConfigMap's
`config.yaml`. Use `checkpoint` with the v1 writer and a valid
`LAMP_REASONING_KEYS` ring in `lampos-runtime-env` only. Use `disabled` for
v0 writes or a deployment without that ring. Runtime rejects a mismatch.
Omitting the declaration leaves Runtime's automatic selection in place,
but `lamp-evolved` fails tool-suite campaigns with
`tool_replay_not_configured`. Drain those campaigns before changing modes
and restart both deployments with the same declaration.
See [the configuration matrix](../../../docs/RUN_CHECKPOINTS.md#align-tool-trials-with-runtime).

The production example reserves 720 direct **lock connections only** across
120 peak Runtime and Realtime pods, or six per pod. Size this for your own
primary after reserving capacity for transaction clients, listeners,
maintenance and failover. Include terminating pods and concurrent rollouts
when setting `database.lockPool.peakReplicas`. The template rejects budgets
below the configured autoscaling maxima plus default rolling surges. A
database can still have insufficient capacity even if the chart renders.

## Placement and automatic scaling

Run the [local rollout rehearsal](../../../docs/KUBERNETES_ROLLOUT.md)
to check CPU scaling, restricted admission, upgrades and rollback on a
disposable kind node.

The base chart leaves placement to the scheduler. The production example
asks Kubernetes to spread each workload across zones and hosts. Replicas of
the same role in this release count together during a rollout. A second
release and other service roles have independent selectors. Check that the
nodes expose both labels before relying on zone placement.

```sh
kubectl get nodes -L topology.kubernetes.io/zone,kubernetes.io/hostname
kubectl get deployment,hpa,pdb -n lampos -l app.kubernetes.io/instance=lamp
kubectl describe hpa -n lampos -l app.kubernetes.io/component=gateway
```

The default `ScheduleAnyway` preference permits a rollout during a capacity
shortage. Set `scheduling.topologySpread.topologyKeys: []` to disable it, or
choose `whenUnsatisfiable: DoNotSchedule` after checking spare capacity and
labels on every eligible node. A hard rule can leave a pod Pending. Neither
rule creates more failure domains.

Gateway, Runtime, Realtime, App and Web use CPU utilization from
`metrics.k8s.io`. Install a resource metrics provider such as Metrics Server
and verify `kubectl top pods -n lampos`. A ServiceMonitor alone does not
supply CPU usage to the autoscaler. Set a positive CPU request for every
workload container, including injected sidecars. The utilization target is
relative to that request. Check `ScalingActive`, current utilization and
available replicas under load. CPU can stay low while a model request or a
queue is waiting on I/O.

An autoscaled Deployment omits `spec.replicas`. Keep its minimum above the
disruption budget's `minAvailable` when a node needs to drain, and check the
upper bound against downstream capacity. To reduce scale-down churn, set
the native autoscaling policy for just the affected role.

```yaml
services:
  gateway:
    hpa:
      behavior:
        scaleDown:
          stabilizationWindowSeconds: 300
```

All seven workload pods run as a non-root user with the runtime's default
seccomp profile. Containers drop all capabilities and use a read-only root
filesystem. The chart disables automatic ServiceAccount token mounts.
Health and readiness use separate endpoints on the Go services. Readiness
allows three seconds for App's database and Gateway checks.

## Rolling updates

The production example waits five seconds after a new replica becomes
ready before counting it as available. It also gives endpoint updates
five seconds to propagate while the old process can still serve requests.
The base chart leaves both settings at zero.

```yaml
scheduling:
  minReadySeconds: 5
  preStopSeconds: 5
```

The chart uses a native [kubelet sleep hook](https://kubernetes.io/docs/concepts/containers/container-lifecycle-hooks/)
on Kubernetes 1.30 and newer. Older clusters omit the hook. Check the
`PodLifecycleSleepAction` feature gate on clusters with non-default settings.
Termination grace includes the hook. Leave enough time for
`config.drainWindow`, worker handoff and server shutdown after it runs.
On drain, LampOS closes idle HTTP/1 connections so a pooled client can
select a ready endpoint. Active streams keep their existing drain deadlines.

## Routing and observability

Set `ingress.host`, `ingress.tls.secretName` and `ingress.controllerNamespace`
for your cluster. The TLS ingress host sets Gateway's public A2A and MCP
origin, and the browser origin on Gateway and Realtime when Web is enabled.
When TLS terminates outside the chart, configure `interop_public_origin` and
`workbench_origin` in `config.yaml` to match the actual HTTPS origins.
Remove `ingress.previewWildcardHost` when preview routing
is disabled. Set `config.edgeAdvertiseURL` only behind a real TLS endpoint
that identifies the individual gateway replica. Direct HTTPS to the plain
HTTP pod listener will fail.

The workbench and its OAuth redirects must share one HTTPS origin. Register
`/sso/v1/auth/oidc/<provider>/callback` for web SSO and
`/v1/connectors/<provider>/callback` for web connectors. Only the exact
connector callback paths go to Web, which forwards the flow proof to App
over `/bff/v1`. Native authorization, revocation, GitHub webhooks and channel
events continue to reach Gateway. A separate native callback client expecting
JSON should use a dedicated Gateway origin. Preserve cookies end to end.
The bundled NGINX annotation disables access logs on this ingress. Also
exclude query strings from any upstream load balancer and proxy logs.

The chart includes the five built-in connectors and the HTTP catalog servers
GitHub, Linear, Notion and Sentry. For each additional OAuth MCP deployment,
copy its `name` from the external ConfigMap into your override file. An entry
named `project-hub` routes `/v1/connectors/mcp.project-hub/callback` to Web.
Keep this list in sync with the ConfigMap during upgrades. This setting
does not install a server or grant access.

```yaml
ingress:
  mcpOAuthServers: [project-hub]
```

The production values require the Prometheus Operator ServiceMonitor CRD
and a NetworkPolicy-capable CNI. Set `monitoring.namespace` to the actual
scraper namespace and configure `monitoring.serviceMonitor.labels` for the
operator selector. Only backend pods expose the named `metrics` port.
The policies permit same-release service traffic, HTTP ingress to Gateway
and App from the ingress namespace and metrics scrapes from the monitoring
namespace. Add explicit rules for separate trusted consumers such as an
external computer fleet. Audit other additive policies in the namespace.
Disabling ServiceMonitor also disables these bundled network policies.

The default monitoring exporter is metrics-only. To send traces, choose
`monitoring.exporter=otlp_grpc` or `otlp_http` and configure the collector.
Keep capture disabled unless authorized. The dashboard's release selector
uses the `lamp_release` target label added by ServiceMonitor.
The writable `/app/var` volume is ephemeral. Collect audit segments to an
authorized retention store before recycling a pod.

## Choose the image source

Test pull access to all five images from your cluster before installing.
The default registry is `ghcr.io/lamp-agent`. For a private registry,
add `global.imagePullSecrets: [registry-access]` under the `global` values
using a pull Secret already provisioned in the release namespace. Keep
the credential out of Helm values. To use an internal mirror, copy the
complete multi-platform indexes and set `global.imageRegistry` to the
mirror and namespace.

Starting with v1.5, the release includes the five immutable image digests
in `release.json`. Check its checksum against the release's `SHA256SUMS.txt`,
then generate an override file with `jq`.

```sh
jq -e '{global: {imageDigests: (.images | select(type == "object" and length == 5))}}' release.json > image-pins.json
```

Add `-f image-pins.json` to the command below. Every enabled workload
must have a digest when pinning. Leave `global.imageTag` empty. A private
registry can use the same pins if it preserved the original indexes.

If the cluster cannot pull from GHCR, [transfer the five public OCI
archives](../../OFFLINE_IMAGES.md) to your registry using the packaged
digests. This keeps the original release indexes intact.

For a custom build, you can also build the five
images from the matching source tag in a clean checkout. Set `REGISTRY`
to a registry and namespace where you have push access, for example
`registry.example.com/agents`. Set `VERSION` to the chart version without
the leading `v`. The following commands publish both Linux architectures
using a multi-platform Buildx builder.

```sh
set -eu
test "$(git rev-parse HEAD)" = "$(git rev-parse "v${VERSION}^{commit}")"
test -z "$(git status --porcelain)"
build() {
  name=$1
  shift
  docker buildx build --platform linux/amd64,linux/arm64 --push \
    -t "${REGISTRY:?}/$name:$VERSION" "$@"
}
build lampos --target allinone --build-arg SERVICE=lampd .
for role in app scheduler evolved; do
  build "lampos-$role" --target service --build-arg "SERVICE=lamp-$role" .
done
build lampos-web --target runner ./web
```

Use `global.imageRegistry` with your registry path. Pin your own registry's
index digests or set `global.imageTag` to your version. Rebuilding from
source can produce different digests from the release.

## Install and check

```sh
helm upgrade --install lamp ./lampos-VERSION.tgz --namespace lampos \
  -f deploy/helm/lampos/values-production.yaml -f cluster-values.yaml \
  --wait --timeout 10m
kubectl get pods,svc,hpa,pdb -n lampos -l app.kubernetes.io/instance=lamp
```

Check the browser login and SSE path and inspect the Prometheus targets.
Import [the dashboard](dashboards/lampos-overview.json) and choose the
namespace/release. Histograms appear after the first corresponding event.
Validate the installation against the
[production checklist](../../../docs/PRODUCTION_READINESS_CHECKLIST.md).
