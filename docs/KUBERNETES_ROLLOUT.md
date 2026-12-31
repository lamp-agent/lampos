# Rehearse a LampOS Helm release on one local node

Use this rehearsal to check that Kubernetes can start the Gateway and App, read CPU measurements, scale the Gateway and serve both processes across an upgrade and rollback. Run it on a disposable Linux amd64 development machine or CI worker with a local Docker socket. Like other kind clusters, the control-plane node is a privileged Docker container. Use a machine intended for that purpose.

## What it covers

- The harness creates one uniquely named [kind](https://kind.sigs.k8s.io/docs/user/configuration/) node on its own Docker network. Only the Kubernetes API and a temporary Gateway forward bind to loopback. It uses a temporary home, Helm state and kubeconfig, verifies the API port and cluster identity, and accepts no destination context.
- The test namespace enforces Kubernetes [Restricted](https://kubernetes.io/docs/concepts/security/pod-security-standards/) admission. The chart starts the real Gateway and App binaries with freshly generated service identities. It uses local in-memory configuration with no ingress, model traffic, persistent data, or production secrets.
- Metrics Server reads CPU usage from the kubelet. One client calls the Gateway capabilities endpoint over loopback. The test requires a high CPU sample, two available Gateway pods, and a return to one available pod after traffic stops. At each step it checks the current generation and healthy pod count of the Gateway disruption budget. The small CPU request and 30-second scale-down window apply only to this fixture.
- Helm installs, upgrades, rolls back and uninstalls the release. Changing the release marker rolls both Deployments with the same binary images. The check compares the live pod templates and verifies that rollback restores the original templates. Use the [application rehearsal](APPLICATION_ROLLOUT.md) to check two different binaries with durable work in flight.
- During each transition the harness samples App readiness and fetches `/bff/v1/system/Capabilities` over a persistent client connection through the Kubernetes Service proxy. Each readiness request also checks Gateway. Sampling continues until the old pods disappear and for another three seconds. A failed sample fails the run. The diagnostic shows a bounded error category, direct Gateway readiness and a snapshot of ready and terminating endpoints.

## Run on GitHub Actions

Open **Actions → LampOS Cluster Rehearsal → Run workflow** and select the default branch. The [manual workflow](../.github/workflows/cluster-rehearsal.yml) needs to be present on that branch. The job runs on a fresh [Ubuntu 24.04 x64 virtual machine](https://docs.github.com/en/actions/reference/runners/github-hosted-runners). Pushes and pull requests do not start it. The checkout has read-only access to the repository and leaves no Git credentials for the rehearsal.

The [worker setup](../deploy/tests/kube_runner.sh) uses a private home and the system Python 3.12 interpreter. It verifies SHA-256 digests before using Go 1.24.13, PyYAML 6.0.3, Helm 3.18.6, kubectl 1.32.8, kind 0.30.0 and the Metrics Server manifest. It verifies Go modules against the checkout, then pulls the two images pinned in [the lab](../deploy/tests/kube_lab.py). No registry login, cloud account, cluster credential or repository secret is needed.

Match the commit on the run page to the revision under review. Check these observations in the job summary.

1. CPU utilization exceeds 50 percent of the 10m request during load. The available Gateway count moves from 1 to 2 and back to 1. The corresponding `PDB disruptions allowed` counts are 0, 1 and 0.
2. Both `upgrade` and `rollback` report all readiness and BFF samples successful, with a positive count of reused client connections. Each failure shows the sample number, a classified outcome and, where available, ready and terminating endpoint counts.
3. The final success line follows chart removal and node cleanup. A missing line, failed step or cancelled run leaves the rehearsal incomplete.

The workflow keeps only stage names, counts and classified outcomes from the live cluster. It uploads no files. For more detail on a failure, repeat the local steps below on the same revision. To check just the tool downloads, digests and offline tests on Ubuntu 24.04 without starting Docker or a cluster, run the following command.

```sh
env -i PATH=/usr/local/bin:/usr/bin:/bin bash deploy/tests/kube_runner.sh --tools-only
```

## Prepare a local worker

Use Go 1.24.13, Python 3.12 with PyYAML, Docker Engine with Linux containers, Helm 3.18.6, kubectl 1.32 and [kind 0.30.0](https://github.com/kubernetes-sigs/kind/releases/tag/v0.30.0). Reserve headroom for Docker, image import and the Go build. The node itself is limited to 2.5 CPUs and 2,560 MiB. The test builds binaries serially before starting the node.

From the repository root, prepare the Go module cache and the two public, pinned images. Keep the original [Metrics Server 0.8.0 release](https://github.com/kubernetes-sigs/metrics-server/releases/tag/v0.8.0) manifest in a private temporary directory. The harness checks its digest before using it.

```sh
go mod download
docker pull --platform linux/amd64 kindest/node:v1.32.8@sha256:abd489f042d2b644e2d033f5c2d900bc707798d075e8186cb65e3f1367a9d5a1
docker pull --platform linux/amd64 registry.k8s.io/metrics-server/metrics-server:v0.8.0@sha256:89258156d0e9af60403eafd44da9676fd66f600c7934d468ccc17e42b199aee2
lab="$(mktemp -d)"
curl -fsSL --proto '=https' --proto-redir '=https' \
  https://github.com/kubernetes-sigs/metrics-server/releases/download/v0.8.0/components.yaml \
  -o "$lab/components.yaml"
```

## Run and interpret the checks

The first two commands render charts and verify isolation settings without starting a cluster. The last command creates the disposable node. It uses the local Docker socket at `/var/run/docker.sock`. Leave other kubeconfigs and Docker contexts unchanged.

```sh
python3 -B deploy/tests/chart_images.py
python3 -B deploy/tests/kube_lab_test.py
python3 -B deploy/tests/kube_delivery.py "$lab/components.yaml"
```

Use the same checks as for the Actions summary. To save just the observations, add `--samples "$lab/samples.txt"` to the last command. A missing measurement fails the test. Inspect the first failing stage before retrying. On normal exit or a handled failure the harness removes the node, its temporary volume and network, the temporary tags and private files. The two prepared images stay available for the next run.

## What still needs a staging cluster

One node cannot demonstrate availability-zone failover. Inspect [workload placement and scaling](../deploy/helm/lampos/README.md#placement-and-automatic-scaling) on a representative cluster with real zone labels and spare capacity. Readiness sampling can miss a brief interruption. Test real client reconnects and long-lived streams separately. Validate ingress TLS, NetworkPolicy enforcement, your metrics pipeline, durable jobs, database migrations and version compatibility against the deployment environment. The seven-service [split deployment test](../deploy/tests/split_delivery.py) covers the other roles with PostgreSQL, Valkey and object storage.

## Baseline measurements

The [original samples](evidence/kubernetes-rollout-baseline.txt) show one available Gateway, two under load and one after load stopped. The first upgrade returned 22 successful App readiness responses out of 23. A separate run recorded 20 of 22 during upgrade and 25 of 28 during rollback. All five errors in that run were HTTP 503 responses from App with `gateway_unavailable`. In the following direct checks Gateway was ready, and both Services had a ready endpoint and a terminating endpoint.

These measurements precede the change to retire idle HTTP/1 connections at drain and the new rollout timing.

## Results after the change

On 2026-12-31 UTC, a [single-node rehearsal](evidence/kubernetes-rollout-keepalive.txt) on Linux amd64 under WSL2 ran the new chart and binaries. It used Go 1.24.13, Helm 3.18.6, kind 0.30.0, Kubernetes 1.32.8, kubectl 1.32.2 and Metrics Server 0.8.0. The Gateway scaled from one to two available pods under 5,016 requests and returned to one after traffic stopped. The disruption budget allowed 0, 1 and 0 voluntary disruptions respectively.

| Transition | App readiness | BFF capabilities | Client connection reuses |
| --- | ---: | ---: | ---: |
| Upgrade | 51/51 | 51/51 | 50 |
| Rollback | 50/50 | 50/50 | 49 |

Neither probe retried a failed request. These are samples from a rolling replacement of the same binaries. They cover the connection from the test client to the Service proxy. They cannot establish zero downtime between samples or compatibility between different binary versions.

The SHA-256 of the original LF-terminated sample file is `d184f032efb0503c3bef3532e4532b8130b90fdea1bd98b13db9e1d7b9d27d00`.
