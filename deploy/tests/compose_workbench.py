"""Exercise the shipped Compose stack through the browser-facing HTTP origin."""
import json
import os
import pathlib
import secrets
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
import uuid

import yaml


ROOT = pathlib.Path(__file__).resolve().parents[2]
HTTP = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def exercise(origin, ticket, compose, replace=("lampd",)):
    token = ""

    def request(path, data=None, headers=None):
        req = urllib.request.Request(origin + "/bff/v1" + path, headers=headers or {})
        if token:
            req.add_header("Authorization", "Bearer " + token)
        if data is not None:
            req.add_header("Content-Type", "application/json")
            req.data = json.dumps(data).encode()
        with HTTP.open(req, timeout=15) as response:
            return json.load(response)

    with HTTP.open(origin, timeout=10) as response:
        assert response.status == 200 and b"<html" in response.read()
    # No OAuth credentials are needed to verify that standalone Web owns both
    # callback families and rejects missing browser proofs with a private page.
    for path in ("/v1/connectors/github/callback", "/v1/connectors/mcp.project-hub/callback",
                 "/sso/v1/auth/oidc/workforce/callback"):
        try:
            with HTTP.open(origin + path, timeout=10):
                raise AssertionError("incomplete OAuth callback succeeded")
        except urllib.error.HTTPError as err:
            with err:
                assert err.code == 400 and err.headers.get_content_type() == "text/html", path
                assert "no-store" in err.headers["Cache-Control"] and err.headers["Referrer-Policy"] == "no-referrer"
    login = {"handle": "personal", "bootstrap_token": ticket}
    token = request("/auth/passwordless", login)["access_token"]
    try:
        request("/auth/passwordless", login)
    except urllib.error.HTTPError as err:
        assert err.code == 401
    else:
        raise AssertionError("one-time login accepted twice")
    sid = request("/me")["primary_session"]["id"]
    session = "/sessions/" + sid
    headers = {"Idempotency-Key": str(uuid.uuid4())}
    message = {"text": "Hello Lumi", "mode": "auto"}
    run = request(session + "/messages", message, headers)["run_id"]
    # Assistant text is projected by the SSE subscriber, not the history API.
    req = urllib.request.Request(origin + "/bff/v1" + session + "/stream?after_seq=0",
                                 headers={"Accept": "text/event-stream", "Authorization": "Bearer " + token})
    deadline = time.monotonic() + 60
    with HTTP.open(req, timeout=20) as stream:
        assert stream.headers.get_content_type() == "text/event-stream"
        for line in stream:
            if time.monotonic() > deadline:
                raise TimeoutError("no completed run through the BFF")
            if line.startswith(b"data:"):
                event = json.loads(line[5:])
                if event.get("run_id") == run and event["type"] == "ui.run.completed":
                    break
        else:
            raise AssertionError("BFF stream ended before completion")
    events = request(session + "/events")
    assert any(e.get("role") == "assistant" for e in events)
    snapshot = request(session + "/snapshot?after_seq=0&limit=200")
    assert any(e.get("run_id") == run and e["type"] == "ui.text.delta" and e["data"].get("text")
               for e in snapshot["events"])
    # Replace the container. Its writable layer and in-process caches disappear.
    compose("up", "-d", "--no-deps", "--force-recreate", "--wait", "--wait-timeout", "90", *replace)
    assert request("/me")["primary_session"]["id"] == sid
    assert request(session + "/messages", message, headers)["run_id"] == run
    assert request(session + "/events") == events
    assert request(session + "/snapshot?after_seq=0&limit=200") == snapshot
    print("Compose login, replay protection, assistant response and restart recovery passed.")


def check_schema_gate(compose):
    # The normal pool always sees public. Probe a separate direct connection
    # first on public, then on a partial restore with a matching version row.
    # The gate must not fill gaps from later schemas in the search path.
    compose("exec", "-T", "postgres", "psql", "-X", "-v", "ON_ERROR_STOP=1",
            "-U", "lamp", "-d", "lamp", "-c",
            "CREATE SCHEMA partial_restore; "
            "CREATE TABLE partial_restore.lamp_schema_version AS SELECT * FROM public.lamp_schema_version")
    for path, healthy in (("public", True), ("partial_restore,public", False)):
        try:
            raw = compose(
                "exec", "-T", "lampd", "/bin/sh", "-ec",
                'export LAMP_POSTGRES_DIRECT_DSN="$LAMP_POSTGRES_DSN&search_path=$1"; '
                'exec /bin/sh /app/start.sh doctor --config /app/configs/active.yaml',
                "doctor", path, capture=True,
            )
        except subprocess.CalledProcessError as error:
            if healthy or error.returncode != 1:
                raise
            raw = error.stdout
        else:
            assert healthy, "doctor accepted a partially restored direct database"
        report = json.loads(raw)
        checks = {c["name"]: c for c in report["checks"] if c["mode"] == "migration-pin"}
        assert report["healthy"] is healthy and checks["database.schema"]["status"] == "ok"
        if healthy:
            assert checks["database.direct"]["status"] == "ok"
            modes = {c["name"]: c["mode"] for c in report["checks"] if c["status"] == "ok"}
            assert modes["valkey"] == "in-process" and modes["artifacts"] == "local-directory"
        else:
            assert checks["database.direct"]["code"] == "schema_mismatch"


def main():
    # Never source the checkout's .env or share its project, ports or volumes.
    project = "lamp-smoke-" + secrets.token_hex(6)
    with tempfile.TemporaryDirectory() as temp:
        directory = pathlib.Path(temp)
        profile = directory / "test.yaml"
        configs = ROOT / "deploy/configs"
        config = yaml.safe_load((configs / "lamp.quickstart.yaml").read_text(encoding="utf-8"))
        config["providers"] = yaml.safe_load((configs / "lamp.loopback.yaml").read_text(encoding="utf-8"))["providers"]
        profile.write_text(yaml.safe_dump(config), encoding="utf-8")
        env_file = directory / "empty.env"
        env_file.touch()
        env = {k: v for k, v in os.environ.items()
               if not k.startswith(("LAMP_", "COMPOSE_")) and k not in ("GEMINI_API_KEY", "OPENAI_API_KEY", "ANTHROPIC_API_KEY")}
        env.update(LAMP_CONFIG_FILE=profile.as_posix(), LAMP_API_PORT="0", LAMP_WEB_PORT="0",
                   LAMP_POSTGRES_PASSWORD=secrets.token_hex(16))

        def compose(*args, capture=False):
            return subprocess.run(
                ["docker", "compose", "--env-file", str(env_file), "-f", "docker-compose.yml",
                 "-p", project, *args], cwd=ROOT, env=env, text=True, check=True,
                stdout=subprocess.PIPE if capture else None,
            ).stdout

        try:
            assert set(compose("config", "--services", capture=True).splitlines()) == {"postgres", "lampd", "web"}
            compose("up", "-d", "--build", "--wait", "--wait-timeout", "150")
            check_schema_gate(compose)
            address = compose("port", "web", "3000", capture=True).strip()
            assert address.startswith("127.0.0.1:")
            ticket = compose("exec", "-T", "lampd", "sed", "-n", "s/^LAMP_PERSONAL_BOOTSTRAP_TOKEN=//p",
                             "/app/var/identity/.env", capture=True).strip()
            assert len(ticket) >= 32
            capabilities = "http://" + address + "/bff/v1/system/Capabilities"
            with HTTP.open(capabilities, timeout=15) as res:
                assert "evolution_lab" not in json.load(res)["available"]
            exercise("http://" + address, ticket, compose)
            # Switch to the real generated persistent fixture after replacing
            # the first-use ticket. Check both startup paths on the same data.
            env.update(LAMP_DEMO_MODE="1", LAMP_EMBED_EVOLUTION="1", LAMP_PERSONAL_BOOTSTRAP_TOKEN=secrets.token_hex(24))
            compose("up", "-d", "--no-deps", "--force-recreate", "--wait", "--wait-timeout", "90", "lampd")
            req = urllib.request.Request(
                "http://" + address + "/bff/v1/auth/passwordless",
                json.dumps({"handle": "personal", "bootstrap_token": env["LAMP_PERSONAL_BOOTSTRAP_TOKEN"]}).encode(),
                {"Content-Type": "application/json"},
            )
            with HTTP.open(req, timeout=15) as res:
                assert json.load(res)["access_token"]
            with HTTP.open(capabilities, timeout=15) as res:
                assert "evolution_lab" in json.load(res)["available"]
            print("Doctor, generated persistent demo, ticket rotation and opt-in evolution checks passed.")
        except Exception:
            compose("ps", "-a")
            compose("logs", "--tail", "25", "lampd", "web", "postgres")
            raise
        finally:
            compose("down", "-v", "--rmi", "local")


if __name__ == "__main__":
    main()
