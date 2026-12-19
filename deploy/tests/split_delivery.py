"""Run each rendered Helm workload on an isolated Docker network.

This tests the real images, commands and service contracts. Kubernetes scheduling,
NetworkPolicy enforcement and ingress certificates still need a cluster.
"""
import os
import re
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile

import yaml

from compose_workbench import ROOT, exercise


def launch(manifest, directory):
    role = "app.kubernetes.io/component"
    deployments = {doc["metadata"]["labels"][role]: doc for doc in
                   yaml.safe_load_all(Path(manifest).read_text(encoding="utf-8-sig"))
                   if doc and doc["kind"] == "Deployment"}
    keys = directory / "keys"
    generator = os.getenv("LAMP_TEST_IDENTITY_BINARY")
    subprocess.run([*([generator] if generator else ["go", "run", "./deploy/identity"]), "-out", str(keys)],
                   cwd=ROOT, check=True)
    # Only specific files are projected. The temporary parent is private.
    for file in keys.glob("*.json"):
        file.chmod(0o644)
    configs = ROOT / "deploy/configs"
    template = yaml.safe_load((configs / "lamp.quickstart.yaml").read_text(encoding="utf-8"))
    template.pop("media_dir")
    template["object_storage"] = {
        "endpoint": "http://minio:9000", "bucket": "lamp", "region": "us-east-1",
        "access_key_env": "LAMP_S3_ACCESS_KEY", "secret_key_env": "LAMP_S3_SECRET_KEY",
    }
    template["providers"] = yaml.safe_load((configs / "lamp.loopback.yaml").read_text(encoding="utf-8"))["providers"]
    config = directory / "config.yaml"
    config.write_text(yaml.safe_dump(template), encoding="utf-8")
    config.chmod(0o644)

    stack = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    services = stack["services"]
    for name in ("lampd", "web", "livekit", "jaeger", "searxng"):
        del services[name]
    for name in ("valkey", "minio", "minio-init"):
        services[name].pop("profiles")
    ticket, signing = secrets.token_hex(24), secrets.token_hex(24)
    password = secrets.token_hex(16)
    dsn = f"postgres://lamp:{password}@postgres:5432/lamp?sslmode=disable"
    private = {"LAMP_S3_ACCESS_KEY": "lamp_fixture", "LAMP_S3_SECRET_KEY": secrets.token_hex(24)}
    for name, doc in deployments.items():
        pod = doc["spec"]["template"]["spec"]
        container, = pod["containers"]
        env = {e["name"]: e["value"] for e in container["env"] if "value" in e}
        ports = {p["name"]: p["containerPort"] for p in container["ports"]}
        probe = container["readinessProbe"]["httpGet"]
        svc = services[name] = {
            "environment": env, "read_only": container["securityContext"]["readOnlyRootFilesystem"],
            "networks": {"default": {"aliases": [doc["metadata"]["name"]]}},
            "depends_on": {"postgres": {"condition": "service_healthy"},
                           "valkey": {"condition": "service_healthy"},
                           "minio-init": {"condition": "service_completed_successfully"}},
            "healthcheck": {"test": ["CMD", "wget", "-qO-", f"http://127.0.0.1:{ports[probe['port']]}{probe['path']}"],
                            "interval": "3s", "timeout": "2s", "retries": 30},
            "tmpfs": [m["mountPath"] + ":uid=10001,gid=10001,mode=0700"
                      for m in container["volumeMounts"] if not m.get("readOnly")],
        }
        if name == "web":
            svc["build"] = {"context": "./web"}
            svc["ports"] = [f"127.0.0.1:0:{ports['http']}"]
            continue
        if name in ("gateway", "runtime", "realtime"):
            svc["image"] = "lampos-split-role:local"
            svc["build"] = {"context": ".", "target": "allinone", "args": {"SERVICE": "lampd"}}
        else:
            svc["build"] = {"context": ".", "target": "service", "args": {"SERVICE": "lamp-" + name}}
        svc["volumes"] = [f"{keys.as_posix()}/jwks.json:/etc/lampos-jwks/jwks.json:ro"]
        if name == "app":
            env.update(LAMP_APP_POSTGRES_DSN=dsn)
            continue
        svc["command"] = container["args"]
        svc["volumes"].extend([
            f"{keys.as_posix()}/{name}.json:/etc/lampos-key/{name}.json:ro",
            f"{config.as_posix()}:/etc/lampos/config.yaml:ro",
            "./deploy/configs/lamp.scheduler.yaml:/etc/lampos/scheduler.yaml:ro",
        ])
        env.update(LAMP_POSTGRES_DSN=dsn, LAMP_VALKEY_URL="redis://valkey:6379")
        if name != "scheduler":
            env.update(private)
        if name in ("gateway", "realtime"):
            env.update(LAMP_CALL_SIGNING_KEY=signing)
        if name == "gateway":
            env.update(LAMP_PERSONAL_BOOTSTRAP_TOKEN=ticket)

    project = "lamp-split-" + secrets.token_hex(6)
    filename = directory / "stack.yml"
    filename.write_text(yaml.safe_dump(stack), encoding="utf-8")
    empty = directory / "empty.env"
    empty.touch()
    env = {k: v for k, v in os.environ.items() if not k.startswith(("LAMP_", "COMPOSE_"))}
    env.update(LAMP_POSTGRES_PASSWORD=password, LAMP_MINIO_USER=private["LAMP_S3_ACCESS_KEY"],
               LAMP_MINIO_PASSWORD=private["LAMP_S3_SECRET_KEY"], COMPOSE_PARALLEL_LIMIT="2")

    def compose(*args, capture=False):
        return subprocess.run(
            ["docker", "compose", "--project-directory", str(ROOT), "--env-file", str(empty),
             "-f", str(filename), "-p", project, *args], cwd=ROOT, env=env, text=True, check=True,
            stdout=subprocess.PIPE if capture else None,
        ).stdout

    try:
        compose("up", "-d", "--build", "--wait", "--wait-timeout", "150")
        for name in deployments.keys() - {"web"}:
            address = services[name]["environment"]["LAMP_METRICS_LISTEN"]
            metrics = compose("exec", "-T", "web", "wget", "-qO-",
                              f"http://{name}:{address.split(':')[-1]}/metrics", capture=True)
            assert "lamp_resilience_defcon_level" in metrics, name
            if name in ("runtime", "realtime"):
                pool = services[name]["environment"]
                expected = min(int(pool["LAMP_PG_LOCK_POOL_MAX_CONNS"]),
                               int(pool["LAMP_PG_LOCK_POOL_BUDGET"]) // int(pool["LAMP_PG_LOCK_POOL_REPLICAS"]))
                gauge = re.search(r'^lamp_pg_lock_pool_connections\{[^}]*state="limit"[^}]*\} (\S+)', metrics, re.M)
                assert gauge and float(gauge[1]) == expected, (name, expected)
            else:
                assert "lamp_pg_lock_pool_connections{" not in metrics, name
        print("All seven split services ready. Remote metrics scraped from six services.")
        web_port = services["web"]["environment"]["PORT"]
        host = compose("port", "web", web_port, capture=True).strip()
        exercise("http://" + host, ticket, compose, ("app", "gateway", "runtime"))
    except Exception:
        compose("ps", "-a")
        compose("logs", "--tail", "8", *deployments)
        raise
    finally:
        compose("down", "-v", "--rmi", "local")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as temp:
        launch(sys.argv[1], Path(temp))
