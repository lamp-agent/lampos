"""Check a rendered production chart against the GitHub release matrix."""
import argparse
from pathlib import Path

import yaml


ROOT = Path(__file__).resolve().parents[2]
LABEL = "app.kubernetes.io/component"


def check_ingress(docs, services, mcp_servers):
    ingress, = [d for d in docs if d and d["kind"] == "Ingress"]
    annotations = ingress["metadata"]["annotations"]
    assert annotations["nginx.ingress.kubernetes.io/enable-access-log"] == "false"
    assert annotations["nginx.ingress.kubernetes.io/proxy-buffering"] == "off"

    def route_map(rule):
        routes = {}
        for route in rule["http"]["paths"]:
            path = route["path"]
            assert path not in routes, ("duplicate route", path)
            backend = route["backend"]["service"]
            role, = [name for name, svc in services.items() if svc["metadata"]["name"] == backend["name"]]
            http, = [p for p in services[role]["spec"]["ports"] if p["name"] == "http"]
            assert backend["port"]["number"] == http["port"], (path, backend)
            routes[path] = (route["pathType"], role)
        return routes

    primary, = [r for r in ingress["spec"]["rules"] if not r["host"].startswith("*.")]
    # Keep exact callbacks above /v1 without catching GitHub webhooks,
    # connector authorization/revocation or the raw OIDC API. /sso stays on Web.
    expected = {
        "/": ("Prefix", "web"), "/bff/v1": ("Prefix", "app"),
        "/v1": ("Prefix", "gateway"), "/mcp": ("Prefix", "gateway"),
        "/a2a": ("Prefix", "gateway"), "/.well-known/agent.json": ("Exact", "gateway"),
    }
    providers = {"github", "google", "linear", "notion", "slack"}
    for name in {"github", "linear", "notion", "sentry", *mcp_servers}:
        providers.add("mcp." + name)
    for provider in providers:
        expected[f"/v1/connectors/{provider}/callback"] = ("Exact", "web")
    actual = route_map(primary)
    assert actual == expected, actual.items() ^ expected.items()
    for preview in ingress["spec"]["rules"]:
        if preview["host"].startswith("*."):
            assert route_map(preview) == {"/": ("Prefix", "gateway")}
    assert any(primary["host"] in tls["hosts"] for tls in ingress["spec"]["tls"])
    return "https://" + primary["host"]


def check(manifest, version=None, mcp_servers=()):
    if version is None:
        version = yaml.safe_load((ROOT / "deploy/helm/lampos/Chart.yaml").read_text(encoding="utf-8"))["appVersion"]
    release = yaml.safe_load((ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8"))
    matrix = release["jobs"]["containers"]["strategy"]["matrix"]["include"]
    images = {row["image"]: row for row in matrix}
    assert len(images) == len(matrix) == 5
    docs = list(yaml.safe_load_all(Path(manifest).read_text(encoding="utf-8-sig")))

    def resources(kind):
        return {doc["metadata"]["labels"][LABEL]: doc for doc in docs if doc and doc["kind"] == kind}

    pods = resources("Deployment")
    services = resources("Service")
    autoscalers = resources("HorizontalPodAutoscaler")
    budgets = resources("PodDisruptionBudget")
    assert set(autoscalers) == {"gateway", "runtime", "realtime", "app", "web"}
    assert set(pods) == set(services) == {"gateway", "runtime", "realtime", "app", "scheduler", "evolved", "web"}
    origin = check_ingress(docs, services, mcp_servers)
    monitor, = [doc["spec"] for doc in docs if doc and doc["kind"] == "ServiceMonitor"]
    scrape, = monitor["endpoints"]
    assert scrape["port"] == "metrics" and scrape["path"] == "/metrics"
    assert scrape["relabelings"][0]["targetLabel"] == "lamp_release"
    assert any(doc and doc["kind"] == "NetworkPolicy" for doc in docs)

    def endpoint(role):
        service = services[role]
        port, = [p["port"] for p in service["spec"]["ports"] if p["name"] == "http"]
        return f"http://{service['metadata']['name']}:{port}"

    for role, deployment in pods.items():
        spec = deployment["spec"]["template"]["spec"]
        container, = spec["containers"]
        selector = deployment["spec"]["selector"]
        assert selector == {"matchLabels": services[role]["spec"]["selector"]}
        assert set(selector["matchLabels"]) == {"app.kubernetes.io/instance", LABEL}
        spread = spec["topologySpreadConstraints"]
        assert {s["topologyKey"] for s in spread} == {"kubernetes.io/hostname", "topology.kubernetes.io/zone"}
        assert all(s["labelSelector"] == selector and s["whenUnsatisfiable"] == "ScheduleAnyway"
                   and s["maxSkew"] == 1 for s in spread)
        assert not spec["automountServiceAccountToken"] and spec["securityContext"]["runAsNonRoot"]
        assert spec["securityContext"]["seccompProfile"]["type"] == "RuntimeDefault"
        sandbox = container["securityContext"]
        assert deployment["spec"]["minReadySeconds"] == 5
        assert container["lifecycle"]["preStop"]["sleep"]["seconds"] == 5 < spec["terminationGracePeriodSeconds"]
        assert sandbox["readOnlyRootFilesystem"] and not sandbox["allowPrivilegeEscalation"]
        assert sandbox["capabilities"]["drop"] == ["ALL"]
        assert ("replicas" in deployment["spec"]) == (role not in autoscalers)
        if role in autoscalers:
            hpa = autoscalers[role]["spec"]
            assert hpa["scaleTargetRef"] == {"apiVersion": "apps/v1", "kind": "Deployment",
                                             "name": deployment["metadata"]["name"]}
            cpu, = hpa["metrics"]
            assert cpu["type"] == "Resource" and cpu["resource"]["name"] == "cpu"
            assert cpu["resource"]["target"]["type"] == "Utilization" and container["resources"]["requests"]["cpu"]
            assert budgets[role]["spec"]["selector"] == selector
            assert budgets[role]["spec"]["minAvailable"] < hpa["minReplicas"] <= hpa["maxReplicas"]
        repo, tag = container["image"].rsplit(":", 1)
        assert tag == version, (role, tag, version)
        shared = role in {"gateway", "runtime", "realtime"}
        assert repo == "ghcr.io/lamp-agent/" + ("lampos" if shared else "lampos-" + role)
        build = images[repo.split("/")[-1]]
        env = {e["name"]: e.get("value") for e in container["env"]}
        ports = {p["name"]: p["containerPort"] for p in container["ports"]}
        service = services[role]
        for port in service["spec"]["ports"]:
            assert port["port"] == ports[port["targetPort"]], role
        for probe, path in [("livenessProbe", "/healthz"), ("readinessProbe", "/readyz")]:
            assert container[probe]["httpGet"] == {"path": "/" if role == "web" else path, "port": "http"}
        labels = service["metadata"]["labels"]
        monitored = all(labels.get(k) == v for k, v in monitor["selector"]["matchLabels"].items())
        assert monitored == (role != "web"), role
        if role == "web":
            assert build["context"] == "./web" and "args" not in container
            assert "metrics" not in ports and "envFrom" not in container
            assert env["LAMP_APP_URL"] == endpoint("app") and int(env["PORT"]) == ports["http"]
            continue
        if shared:
            assert build["target"] == "allinone" and build["service"] == "lampd"
        else:
            assert build["target"] == "service" and build["service"] == "lamp-" + role
        assert (ROOT / "cmd" / build["service"] / "main.go").is_file()
        listener = {"app": "LAMP_APP_LISTEN", "scheduler": "LAMP_SCHEDULER_LISTEN",
                    "evolved": "LAMP_EVOLUTION_LISTEN"}.get(role, "LAMP_LISTEN")
        assert env[listener] == f"0.0.0.0:{ports['http']}", role
        assert env["LAMP_METRICS_LISTEN"] == f"0.0.0.0:{ports['metrics']}"
        assert env["LAMP_TELEMETRY_EXPORTER"] == "prometheus"
        if role == "gateway":
            assert env["LAMP_INTEROP_PUBLIC_ORIGIN"] == origin
            assert env["LAMP_REALTIME_URL"] == endpoint("realtime")
            assert env["LAMP_EVOLUTION_URL"] == endpoint("evolved")
        if role in {"gateway", "runtime"}:
            assert env["LAMP_SCHEDULER_URL"] == endpoint("scheduler")
        if role in {"gateway", "scheduler", "realtime"}:
            assert env["LAMP_RUNTIME_URL"] == endpoint("runtime")
        if role == "app":
            assert env["LAMP_GATEWAY_URL"] == endpoint("gateway")
        if role in {"gateway", "realtime"}:
            assert env["LAMP_WORKBENCH_ORIGIN"] == origin
        if role in {"runtime", "realtime"}:
            assert int(env["LAMP_PG_LOCK_POOL_BUDGET"]) >= int(env["LAMP_PG_LOCK_POOL_REPLICAS"]) > 0
        else:
            assert "LAMP_PG_LOCK_POOL_BUDGET" not in env
        assert env["LAMP_AUDIT_DIR"].startswith("/app/var/")
        assert any(m["mountPath"] == "/app/var" for m in container["volumeMounts"])
        projected = [v["secret"] for v in spec["volumes"] if "secret" in v]
        if role == "app":
            assert not projected and "args" not in container and "LAMP_APP_POSTGRES_DSN" in env
        else:
            if shared:
                selected = "harness" if role == "runtime" else role
                assert container["args"] == ["--roles", selected, "--config", "/etc/lampos/config.yaml"], role
            else:
                config = "scheduler.yaml" if role == "scheduler" else "config.yaml"
                assert container["args"] == ["--config", "/etc/lampos/" + config], role
            signing, = projected
            assert signing["items"] == [{"key": role + ".json", "path": role + ".json"}]
            assert env[f"LAMP_{role.upper()}_SIGNING_KEY_FILE"] == f"/etc/lampos-key/{role}.json"
    print("Validated seven workloads, release tags, signing files, listeners, probes, OAuth and scrape routing.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("manifest")
    parser.add_argument("version", nargs="?")
    parser.add_argument("--mcp-server", action="append", default=[])
    args = parser.parse_args()
    check(args.manifest, args.version, args.mcp_server)
