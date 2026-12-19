"""Run the Personal launcher and BFF on an isolated, disposable Compose project."""
import base64
import json
import os
import re
import secrets
import shutil
import subprocess
import sys
import urllib.request

from websockets.sync.client import connect

from compose_workbench import HTTP, ROOT, exercise


def check_evolution(origin, *, enabled):
    with HTTP.open(origin + "/bff/v1/system/Capabilities", timeout=15) as response:
        assert ("evolution_lab" in json.load(response)["available"]) is enabled


def exercise_voice(origin, auth):
    """Use the same browser-facing HTTP origin, WS protocols and PCM format as Web."""
    calls = "/bff/v1/realtime/calls"
    request = urllib.request.Request(
        origin + calls,
        json.dumps({"mode": "VOICE_ONLY", "transport": "websocket", "sync_call_context": False}).encode(),
        {**auth, "Content-Type": "application/json"})
    with HTTP.open(request, timeout=15) as response:
        room = json.load(response)
    path = calls + "/" + room["call_id"]
    assert room["signaling_url"] == path + "/ws"
    with connect(origin.replace("http://", "ws://") + room["signaling_url"], origin=origin,
                 subprotocols=["lamp.v1", "lamp.ticket." + room["token"]], proxy=None,
                 open_timeout=10, close_timeout=3) as socket:
        assert socket.subprotocol == "lamp.v1"
        socket.send(json.dumps({"type": "client.set_mode", "mode": "VOICE_ONLY"}))
        # One voiced frame followed by enough silence for the fixture's VAD.
        socket.send(b"\x00\x10\x00\xf0" * 240)
        socket.send(bytes(12_000))
        for _ in range(32):
            frame = json.loads(socket.recv(timeout=10))
            if frame["type"] == "audio.chunk":
                assert frame["turn_id"] and frame["sample_rate_hz"] == 24_000 and frame["channels"] == 1
                pcm = base64.b64decode(frame["data"], validate=True)
                assert len(pcm) % 2 == 0 and any(pcm)
                break
        else:
            raise AssertionError("no assistant PCM through the WebSocket proxy")
        with HTTP.open(urllib.request.Request(origin + path, method="DELETE", headers=auth), timeout=10) as reply:
            assert reply.status == 204
    print("Personal browser-origin WebSocket upgrade and two-way PCM passed.")


def main():
    shell = shutil.which("pwsh") if "--pwsh" in sys.argv else shutil.which("powershell.exe") or shutil.which("pwsh")
    if not shell:
        raise RuntimeError("Install PowerShell 7 or Windows PowerShell.")
    profile = "ci" + secrets.token_hex(8)
    project = "lampos-personal-" + profile
    state = ROOT / "var" / "personal" / profile
    env_file = state / ".env"
    assert not state.exists()
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(("LAMP_", "COMPOSE_")) and k not in
           ("OPENAI_API_KEY", "GEMINI_API_KEY", "ANTHROPIC_API_KEY")}

    def compose(*args):
        subprocess.run(["docker", "compose", "--env-file", str(env_file), "-f", "docker-compose.yml",
                        "-p", project, *args], check=True, cwd=ROOT, env=env)

    def ticket():
        match = re.search(r"^LAMP_PERSONAL_BOOTSTRAP_TOKEN=([a-f0-9]{64})$",
                          env_file.read_text(encoding="ascii"), re.M)
        assert match
        return match[1]

    def launch(action, *flags, fail=False):
        # A preexisting shell profile must not change the service set, model or ticket.
        injected = dict(env, COMPOSE_PROFILES="voice", LAMP_DEMO_MODE="0", LAMP_EMBED_EVOLUTION="0",
                        LAMP_API_PORT="1", LAMP_WEB_PORT="2", LAMP_INTEROP_PUBLIC_ORIGIN="http://127.0.0.1:1",
                        LAMP_WORKBENCH_ORIGIN="http://127.0.0.1:2",
                        LAMP_PERSONAL_BOOTSTRAP_TOKEN=secrets.token_hex(32))
        result = subprocess.run([shell, "-NoProfile", "-File", str(ROOT / "LampOS.ps1"), action,
                                 "-NoBrowser", "-ProfileName", profile, *flags],
                                env=injected, cwd=ROOT, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT, text=True, errors="replace", timeout=1200)
        if env_file.exists():
            for secret in env_file.read_text(encoding="ascii").splitlines()[5:8]:
                assert secret.split("=", 1)[1] not in result.stdout
        if fail:
            assert result.returncode != 0
            return
        if result.returncode:
            raise RuntimeError("Launcher failed during " + action + "\n" + result.stdout[-1200:])
        if action != "stop":
            web = re.search(r"Workbench\s+(http://127\.0\.0\.1:\d+)", result.stdout)
            api = re.search(r"API\s+(http://127\.0\.0\.1:\d+)", result.stdout)
            assert web and api and web[1] != api[1]
            return web[1], api[1]

    try:
        launch("login", fail=True)
        assert not state.exists(), "login created an unknown profile"
        origin, api = launch("start")
        check_evolution(origin, enabled=True)
        assert launch("status") == (origin, api)
        launch("start", "-Provider", "openai", fail=True)
        canvas = None
        if "--browser" in sys.argv:
            # Only the fresh test profile may receive the first-use demo.
            # Never include its ticket in process arguments, URLs or logs.
            browser_env = dict(env, LAMP_WORKBENCH_TEST_URL=origin, DEBUG="")
            for name in ("LAMP_UI_PLAYWRIGHT", "LAMP_UI_BROWSER_CHANNEL"):
                if name in os.environ:
                    browser_env[name] = os.environ[name]
            result = subprocess.run(["node", "web/tests/lumi-browser.cjs", "--personal"],
                                    cwd=ROOT, env=browser_env, input=ticket(), text=True,
                                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                    encoding="utf-8", errors="replace", timeout=120)
            found = re.search(r"^personal-canvas=([0-9a-f-]{36})$", result.stdout, re.M)
            if result.returncode or not found:
                message = result.stdout.replace(ticket(), "[redacted]")
                raise RuntimeError("Personal browser demo failed\n" + message[-900:])
            canvas = found[1]
            print("Personal browser launch, Team pilot and Canvas edit passed.")
            assert launch("login") == (origin, api)
        first = ticket()
        exercise(origin, first, compose)

        # exercise() recreated lampd with plain Compose defaults, just like
        # a running pre-upgrade profile. Adopt its bindings and enable the
        # lab without touching credentials or the consumed ticket.
        check_evolution(origin, enabled=False)
        saved = env_file.read_text(encoding="ascii").splitlines()
        assert saved[0] == "# LampOS Personal v2 demo"
        assert len(saved) == 9 and saved[8] == "LAMP_INTEROP_PUBLIC_ORIGIN=" + api
        invalid = [*saved[:8], "LAMP_INTEROP_PUBLIC_ORIGIN=" + origin]
        env_file.write_text("\n".join(invalid) + "\n", encoding="ascii")
        launch("login", fail=True)
        assert env_file.read_text(encoding="ascii").splitlines() == invalid
        legacy = ["# LampOS Personal v1 demo", *saved[1:3], "LAMP_API_PORT=0", "LAMP_WEB_PORT=0", *saved[5:8]]
        env_file.write_text("\n".join(legacy) + "\n", encoding="ascii")
        assert launch("status") == (origin, api)
        assert env_file.read_text(encoding="ascii").splitlines() == legacy
        assert launch("start") == (origin, api)
        check_evolution(origin, enabled=True)
        assert env_file.read_text(encoding="ascii").splitlines() == saved
        launch("stop")
        assert ticket() == first
        assert launch("start") == (origin, api)
        assert ticket() == first
        assert launch("login") == (origin, api)
        check_evolution(origin, enabled=True)
        print("Personal demo evolution capability on fresh, upgraded and restarted profiles passed.")
        assert ticket() != first
        rotated = env_file.read_text(encoding="ascii").splitlines()
        assert rotated[:7] == saved[:7] and rotated[8:] == saved[8:]
        request = urllib.request.Request(
            origin + "/bff/v1/auth/passwordless",
            json.dumps({"handle": "personal", "bootstrap_token": ticket()}).encode(),
            {"Content-Type": "application/json"})
        with HTTP.open(request, timeout=15) as response:
            auth = {"Authorization": "Bearer " + json.load(response)["access_token"]}
        exercise_voice(origin, auth)
        with HTTP.open(urllib.request.Request(origin + "/bff/v1/me", headers=auth), timeout=15) as response:
            session = json.load(response)["primary_session"]["id"]
        url = origin + "/bff/v1/sessions/" + session + "/events"
        with HTTP.open(urllib.request.Request(url, headers=auth), timeout=15) as response:
            assert any(e.get("role") == "assistant" for e in json.load(response))
        if canvas:
            url = origin + "/bff/v1/canvases/" + canvas + "?session_id=" + session
            with HTTP.open(urllib.request.Request(url, headers=auth), timeout=15) as response:
                doc = json.load(response)
            assert doc["current_revision"] == 2 and doc["session_id"] == session
            assert doc["content"] == "# Orbit team pilot\n\nUpdated by the owner."
            print("Personal edited Canvas v2 persisted through restart and ticket rotation.")

        # A SYSTEM Agent cannot be reconfigured. Create a private Agent and
        # explicitly opt in to A2A in this disposable profile only.
        def gateway(method, path, body=None):
            req = urllib.request.Request(api + path, method=method, headers=auth)
            if body is not None:
                req.add_header("Content-Type", "application/json")
                req.data = json.dumps(body).encode()
            with HTTP.open(req, timeout=15) as response:
                if "/interop" in path or path.startswith("/a2a/"):
                    assert response.headers["X-Lamp-Interop-Origin"] == api
                return json.load(response)

        agents = "/v1/agent-api/agents"
        agent = "origin-check"
        gateway("POST", agents, {"agent_id": agent, "visibility": "PRIVATE", "archetype": "TASK_SPECIALIST",
                                 "version": {"system_prompt": "Review a document."}})
        gateway("POST", "/v1/me/agents/" + agent + "/install", {})
        policy = agents + "/" + agent + "/interop"
        gateway("PUT", policy, {"a2a_enabled": True})
        endpoint = "/a2a/v1/agents/" + agent
        for path in (policy + "/card", endpoint + "/agent.json"):
            assert gateway("GET", path)["url"] == api + endpoint
        print("Personal login, origin migration, restart, ticket rotation and A2A discovery passed.")
    finally:
        if env_file.is_file() and not env_file.is_symlink() and state.resolve() == state:
            compose("down", "-v", "--rmi", "local")
            env_file.unlink()
            (state / "launcher.lock").unlink(missing_ok=True)
            state.rmdir()


if __name__ == "__main__":
    main()
