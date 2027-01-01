"""Exercise Helm lifecycle and real CPU scaling in one disposable, offline kind cluster."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import contextlib
import http.client
import json
from pathlib import Path
import re
import secrets
import selectors
import signal
import ssl
import subprocess
import threading
import time

import yaml

from kube_lab import CHART, ROOT, checked_metrics, cluster, require


RELEASE = "drill"
BASE = RELEASE + "-lampos-"
GATEWAY = BASE + "gateway"
APP = BASE + "app"
ROLE = "app.kubernetes.io/component"


def values(prefix):
    # The fixture exercises two real processes. No ingress, model, worker,
    # production projection store or pre-existing secret is involved.
    services = {name: {"enabled": False} for name in ("runtime", "realtime", "scheduler", "evolved", "web")}
    for name in ("gateway", "app"):
        scale = name == "gateway"
        services[name] = {
            "enabled": True, "replicas": 1, "gomemlimitMiB": 96,
            "pdb": {"enabled": scale, "minAvailable": 1},
            "hpa": {"enabled": scale, "minReplicas": 1, "maxReplicas": 2,
                    "targetCPUUtilizationPercentage": 50, "behavior": {
                        "scaleDown": {"stabilizationWindowSeconds": 30}}},
            "resources": {"requests": {"cpu": "10m", "memory": "32Mi"},
                          "limits": {"cpu": "250m", "memory": "128Mi"}},
        }
    return {
        "global": {"imageRegistry": prefix, "imageTag": "lab", "imagePullPolicy": "Never"},
        "ingress": {"enabled": False}, "services": services,
        "scheduling": {"minReadySeconds": 5, "preStopSeconds": 5,
                       "topologySpread": {"topologyKeys": ["kubernetes.io/hostname"]}},
    }


def provision(lab, metrics):
    labels = {"pod-security.kubernetes.io/enforce": "restricted", "pod-security.kubernetes.io/enforce-version": "v1.32"}
    namespace = {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": lab.name, "labels": labels}}
    lab.kube("create", "-f", "-", data=json.dumps(namespace))
    deployment, = [d for d in metrics if d["kind"] == "Deployment"]
    pod = deployment["spec"]["template"]["spec"]
    server, = pod["containers"]
    server.update(image=lab.prefix + "/metrics:v0.8.0", imagePullPolicy="Never")
    # kind's kubelet serves a private certificate for the node hostname.
    # Trust only that public chain and connect by its actual DNS name.
    cert = lab.cmd("docker", "exec", lab.node, "cat", "/var/lib/kubelet/pki/kubelet.crt")
    require(re.fullmatch(r"(?:-----BEGIN CERTIFICATE-----\n[A-Za-z0-9+/=\n]+-----END CERTIFICATE-----\s*)+",
                         cert), "Unexpected kubelet certificate")
    addresses = {a["type"]: a["address"] for a in lab.get("node", lab.node)["status"]["addresses"]}
    require(addresses["Hostname"] == lab.node, "Unexpected kubelet hostname")
    pod["hostAliases"] = [{"ip": addresses["InternalIP"], "hostnames": [lab.node]}]
    pod["volumes"].append({"name": "kubelet", "configMap": {"name": "kubelet-public"}})
    server["volumeMounts"].append({"name": "kubelet", "mountPath": "/kubelet", "readOnly": True})
    server["args"] = [a for a in server["args"] if not a.startswith("--kubelet-preferred-address-types=")]
    server["args"].extend(["--kubelet-preferred-address-types=Hostname", "--kubelet-certificate-authority=/kubelet/ca.crt"])
    metrics.insert(0, {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {
        "name": "kubelet-public", "namespace": "kube-system"}, "data": {"ca.crt": cert}})
    lab.kube("apply", "-f", "-", "-n", "kube-system", data=yaml.safe_dump_all(metrics))
    keys = lab.dir / "keys"
    fixture = yaml.safe_load((ROOT / "deploy/configs/lamp.loopback.yaml").read_bytes())
    config = {"listen": "0.0.0.0:8080", "storage": {"driver": "memory"}, "media_dir": "/app/var/media",
              "providers": fixture["providers"], "principals": [
                  {"tenant_id": "lab", "user_id": "test", "token_env": "LAMP_USER_TOKEN"}]}
    for kind, name, contents in (
        ("ConfigMap", "lampos-config", {"config.yaml": yaml.safe_dump(config)}),
        ("ConfigMap", "lampos-jwks", {"jwks.json": (keys / "jwks.json").read_text()}),
        ("Secret", "lampos-signing-keys", {"gateway.json": (keys / "gateway.json").read_text()}),
        ("Secret", "lampos-gateway-env", {"LAMP_USER_TOKEN": secrets.token_hex(32),
                                           "LAMP_CALL_SIGNING_KEY": secrets.token_hex(32)}),
        ("Secret", "lampos-app-env", {"LAMP_APP_POSTGRES_DSN": ""}),
    ):
        obj = {"apiVersion": "v1", "kind": kind, "metadata": {"name": name},
               "stringData" if kind == "Secret" else "data": contents}
        lab.kube("create", "-f", "-", data=json.dumps(obj), quiet=True)


def ready(lab, revision):
    hashes = {}
    for name in (GATEWAY, APP):
        lab.kube("rollout", "status", f"deployment/{name}", "--timeout=90s", timeout=100)
        obj = lab.get("deployment", name)
        role = obj["metadata"]["labels"][ROLE]
        selector = obj["spec"]["selector"]["matchLabels"]
        require(selector == {ROLE: role, "app.kubernetes.io/instance": RELEASE}, "Incorrect workload selector")
        pods = lab.get("pods", "-l", f"{ROLE}={role},app.kubernetes.io/instance={RELEASE}")["items"]
        live = [p for p in pods if not p["metadata"].get("deletionTimestamp")]
        require(live, "No live replicas")
        for pod in live:
            spec = pod["spec"]
            security = spec["securityContext"]
            container, = spec["containers"]
            status, = pod["status"]["containerStatuses"]
            require(status["ready"] and status["restartCount"] == 0, "Pod was unready or restarted")
            require(not spec["automountServiceAccountToken"] and security["runAsNonRoot"]
                    and security["seccompProfile"]["type"] == "RuntimeDefault", "Unexpected pod security settings")
            guard = container["securityContext"]
            require(not guard["allowPrivilegeEscalation"] and guard["readOnlyRootFilesystem"]
                    and guard["capabilities"]["drop"] == ["ALL"], "Unexpected container rights")
            require(obj["spec"]["minReadySeconds"] == 5 and container["lifecycle"]["preStop"]["sleep"]["seconds"] == 5,
                    "Rollout settings missing from the live deployment")
            spread, = spec["topologySpreadConstraints"]
            require(spread["labelSelector"]["matchLabels"] == selector, "Spread selector differs from Deployment")
            marker, = [e["value"] for e in container["env"] if e["name"] == "LAMP_RELEASE"]
            require(marker == revision, "Wrong Helm release on a serving pod")
        digest, = {pod["metadata"]["labels"]["pod-template-hash"] for pod in live}
        hashes[role] = digest
        for probe in ("healthz", "readyz"):
            lab.kube("get", "--raw", f"/api/v1/namespaces/{lab.name}/services/{name}:http/proxy/{probe}")
    return hashes


@contextlib.contextmanager
def forward(lab):
    # Forward only the disposable gateway to an OS-assigned loopback port.
    cmd = ["kubectl", "--kubeconfig", lab.config, "--context", "kind-" + lab.name,
           "--namespace", lab.name, "port-forward", "--address", "127.0.0.1", "service/" + GATEWAY, ":http"]
    with subprocess.Popen(cmd, env=lab.env, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True) as p:
        try:
            with selectors.DefaultSelector() as stream:
                stream.register(p.stdout, selectors.EVENT_READ)
                require(stream.select(15), "Gateway forwarding timed out")
            match = re.fullmatch(r"Forwarding from 127\.0\.0\.1:(\d+) -> 8080", p.stdout.readline().strip())
            require(match, "No private loopback forward")
            with contextlib.closing(http.client.HTTPConnection("127.0.0.1", int(match[1]), timeout=3)) as client:
                yield client
        finally:
            p.terminate()
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()


def budget_ready(pdb, count):
    status = pdb.get("status", {})
    return (status.get("observedGeneration") == pdb["metadata"]["generation"]
            and status.get("expectedPods") == status.get("currentHealthy") == count
            and status.get("desiredHealthy") == 1 and status.get("disruptionsAllowed") == count - 1)


def scale(lab, count, client=None):
    end, check_at, sent = time.monotonic() + 180, 0, 0
    last = None
    requested = False
    while time.monotonic() < end:
        now = time.monotonic()
        if now >= check_at:
            check_at = now + 4
            hpa = lab.get("hpa", GATEWAY)
            status = hpa.get("status", {})
            current = [m["resource"]["current"].get("averageUtilization") for m in status.get("currentMetrics", [])
                       if m.get("resource", {}).get("name") == "cpu"]
            condition = {c["type"]: c["status"] for c in status.get("conditions", [])}
            state = (current, status.get("currentReplicas"), status.get("desiredReplicas"))
            require(all(v is None or type(v) is int and v >= 0 for v in (*current, *state[1:])),
                    "Invalid CPU or replica count")
            if sent > 0 and current and current[0] is not None and current[0] > 50 and state[2] == 2:
                requested = True
            if state != last:
                usage = f"{current[0]}%" if current and current[0] is not None else "pending"
                lab.report(f"CPU utilization {usage}, replicas {state[1]} -> {state[2]}")
                last = state
            if (condition.get("ScalingActive") == "True" and current and current[0] is not None
                    and state[1:] == (count, count) and (count == 1 and current[0] <= 50 or requested)
                    and lab.get("deployment", GATEWAY)["status"].get("availableReplicas") == count
                    and budget_ready(lab.get("pdb", GATEWAY), count)):
                lab.report(f"Observed {count} available gateways after {sent} requests, "
                           f"PDB disruptions allowed {count - 1}")
                return
        if client is None:
            time.sleep(2)
            continue
        # One connection, at most 200 read-only requests/s, no inference or user data.
        client.request("GET", "/v1/system/Capabilities")
        response = client.getresponse()
        require(response.status == 200 and "gateway" in json.load(response)["roles"], "Unexpected capabilities")
        sent += 1
        time.sleep(max(0, now + .005 - time.monotonic()))
    raise RuntimeError(f"No CPU-driven convergence to {count} replicas, last state {last}")


def sample_route(lab, service, client=None):
    path = f"/api/v1/namespaces/{lab.name}/services/{service}:http/proxy/"
    try:
        if client is None:
            code, data = lab.probe(path + "readyz")
        else:
            client.request("GET", path + "bff/v1/system/Capabilities")
            response = client.getresponse()
            code, data = response.status, response.read(65536)
    except ssl.SSLError:
        return "API TLS failure"
    except TimeoutError:
        return "API timeout"
    except (OSError, http.client.HTTPException):
        return "API connection failed"
    if code == 200:
        if client is not None:
            try:
                if json.loads(data)["roles"] != ["gateway"]:
                    return "wrong backend"
            except (ValueError, KeyError, TypeError):
                return "invalid capabilities"
        return "ready"
    for marker in ("gateway_unavailable", "view_store_unavailable", "draining", "no endpoints available",
                   "connection refused", "connection reset", "i/o timeout", "error trying to reach service"):
        if marker.encode() in data.lower():
            return f"HTTP {code} ({marker})"
    return f"HTTP {code}"


def endpoint_counts(lab):
    try:
        code, data = lab.probe(f"/apis/discovery.k8s.io/v1/namespaces/{lab.name}/endpointslices")
        if code != 200:
            return f"endpoint query HTTP {code}"
        counts = {}
        for row in json.loads(data)["items"]:
            name = row["metadata"]["labels"]["kubernetes.io/service-name"]
            if name in (APP, GATEWAY):
                conditions = [e["conditions"] for e in row.get("endpoints") or ()]
                ready = sum(c.get("ready") is True for c in conditions)
                ending = sum(c.get("terminating") is True for c in conditions)
                counts[name] = f"{ready} ready, {ending} terminating"
        return counts
    except (OSError, http.client.HTTPException, ValueError, KeyError):
        return "endpoint query failed"


@contextlib.contextmanager
def check_during_rollout(lab, action):
    # App readiness includes Gateway readiness. Follow the stable Service
    # while both Deployment controllers replace their pods.
    stop = threading.Event()
    results = []

    def sample():
        reused = 0
        with contextlib.closing(lab.api_connection()) as client:
            while not stop.is_set():
                state = sample_route(lab, APP)
                previous = client.sock
                api = sample_route(lab, APP, client)
                if previous is not None and client.sock is previous:
                    reused += 1
                results.append((state == "ready", api == "ready"))
                if not all(results[-1]):
                    lab.report(f"{action} sample {len(results)}: App {state}, BFF {api}, "
                               f"Gateway {sample_route(lab, GATEWAY)}, endpoints {endpoint_counts(lab)}")
                    client.close()
                stop.wait(.5)
        return reused

    with ThreadPoolExecutor(max_workers=1) as pool:
        monitor = pool.submit(sample)
        try:
            yield
            # A Helm wait can end before terminating replicas leave the
            # endpoint set. Keep checking until those processes are gone.
            end = time.monotonic() + 80
            while time.monotonic() < end:
                pods = lab.get("pods", "-l", "app.kubernetes.io/instance=" + RELEASE)["items"]
                if pods and all(not p["metadata"].get("deletionTimestamp") for p in pods):
                    break
                time.sleep(1)
            else:
                raise RuntimeError("Old pods did not terminate")
            time.sleep(3)
        finally:
            stop.set()
            reused = monitor.result()
    lab.report(f"{action}: ready {sum(r[0] for r in results)}/{len(results)}, "
               f"BFF {sum(r[1] for r in results)}/{len(results)}, reused client connection {reused} times")
    require(reused and results and all(all(r) for r in results), "Readiness or BFF continuity failed during rollout")


def exercise(lab, metrics):
    lab.report("Provision Metrics Server and the restricted namespace")
    provision(lab, metrics)
    cfg = json.dumps(values(lab.prefix))
    args = [RELEASE, str(CHART), "-f", "-", "--wait", "--timeout", "150s"]
    lab.report("Install the chart and verify pod security and readiness")
    lab.helm("install", *args, "--set-string", "global.release=first", data=cfg)
    original = ready(lab, "first")
    lab.report("Check CPU scaling and disruption budgets")
    scale(lab, 1)
    with forward(lab) as client:
        scale(lab, 2, client)
    scale(lab, 1)
    lab.report("Upgrade both Deployments")
    with check_during_rollout(lab, "upgrade"):
        lab.helm("upgrade", *args, "--set-string", "global.release=second", data=cfg)
        updated = ready(lab, "second")
    require(all(original[r] != updated[r] for r in original), "Upgrade did not roll both workloads")
    lab.report("Roll back both Deployments")
    with check_during_rollout(lab, "rollback"):
        lab.helm("rollback", RELEASE, "1", "--wait", "--timeout", "150s")
        require(ready(lab, "first") == original, "Rollback did not restore the original pod templates")
    history = json.loads(lab.helm("history", RELEASE, "-o", "json"))
    require([h["status"] for h in history] == ["superseded", "superseded", "deployed"], "Unexpected Helm history")
    lab.report("Uninstall the chart and remove the private node")
    lab.helm("uninstall", RELEASE, "--wait", "--timeout", "120s")
    require(not lab.get("deployment,service,hpa,pdb", "-l", "app.kubernetes.io/instance=" + RELEASE)["items"],
            "Chart resources survived uninstall")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("components", type=Path, help="Unmodified Metrics Server v0.8.0 components.yaml")
    parser.add_argument("--samples", type=Path, help="Append only classified measurements to this file")
    args = parser.parse_args()
    metrics = checked_metrics(args.components)
    # Let the resource cleanup stack run on CI cancellation as well as Ctrl+C.
    def stop(_signal, _frame):
        raise SystemExit("Stopping the local cluster rehearsal")

    signal.signal(signal.SIGTERM, stop)
    with args.samples.open("a", encoding="utf-8") if args.samples else contextlib.nullcontext() as samples:
        with cluster(samples) as lab:
            exercise(lab, metrics)
        lab.report("Helm install, restricted pods, HPA 1 -> 2 -> 1, upgrade, rollback, uninstall and node cleanup passed.")


if __name__ == "__main__":
    main()
