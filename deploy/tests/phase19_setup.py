"""Five-process evolution fixture using the recovery suite's isolated database and test PKI."""

import contextlib
from dataclasses import dataclass, field
from pathlib import Path
import subprocess
import tempfile
from typing import Callable
import uuid

from phase4_recovery import ROOT, base, call, cluster, database, free_ports, status
from phase11_interaction import start_app


@dataclass
class EvolutionStack:
    work: Path
    dsn: str = field(repr=False)
    gateway: str
    runtime: str
    scheduler: str
    evolved: str
    bff: str
    agent_id: str
    primary_session_id: str
    _tokens: dict = field(repr=False)
    restart_runtime: Callable[[], None] = field(repr=False)
    crash_runtime: Callable[[], None] = field(repr=False)

    def auth(self, handle="owner"):
        return self._tokens[handle]

    @property
    def token(self):
        return self.auth()


@contextlib.contextmanager
def evolution_stack(model, agent_id="evolution-fixture", agent_version=None, configure=None, lumi_id=None):
    """Start a private tenant specialist and open its first task through the public API.

    model is the HTTP server returned by phase4_recovery.listen. Its request
    model names distinguish production turns, arena trials and architect jobs.
    configure(role, config, env) may override each service's fixture settings.
    """
    roles = ("runtime", "gateway", "scheduler", "evolved", "app")
    with tempfile.TemporaryDirectory(prefix="lamp-evolution-") as tmp, database() as dsn, contextlib.ExitStack() as stack:
        work = Path(tmp)
        subprocess.run(["go", "build", "-o", tmp + "/", *("./cmd/lamp-" + r for r in roles)],
                       cwd=ROOT, check=True)
        subprocess.run(["go", "run", "./deploy/identity", "-out", str(work / "keys")], cwd=ROOT, check=True)
        tools = ["current_time", "load_skills"]
        mode = "evolution-" + uuid.uuid4().hex[:12]

        def setup(role, cfg, env):
            if role == "scheduler":
                cfg.clear()
                cfg["scheduler"] = {"listen": f"127.0.0.1:{sched}", "poll_interval": "50ms",
                                    "media_runtime_url": base(runtime)}
                env["LAMP_POSTGRES_DSN"] = dsn
            else:
                cfg.update(runtime_url=base(runtime), scheduler_url=base(sched))
                cfg["profiles"] = {p: {"tool_names": tools, "max_steps": 12} for p in ("primary", "worker")}
                cfg["durable"].update(lease_ttl="45s", heartbeat_interval="3s")
                endpoints = cfg["providers"]["endpoints"]
                endpoints["chat"]["model"] = "fixture-eval" if role == "evolved" else "fixture-live"
                endpoints["architect"] = {**endpoints["chat"], "model": "fixture-architect"}
                cfg["providers"]["routes"]["evolution.architect"] = ["architect"]
                if role == "evolved":
                    env.update(LAMP_EVOLUTION_LISTEN=cfg["listen"], LAMP_EVOLUTION_POSTGRES_DSN=dsn,
                               LAMP_POSTGRES_DSN=dsn)
                if role == "gateway":
                    cfg["evolution_url"] = base(evolved)
            if configure:
                configure(role, cfg, env)

        _, _, _, switch, tickets, launch = cluster(stack, work, dsn, mode, model, setup)
        # Select all five ports together once the fixture servers are bound.
        # Separate batches can reuse the runtime port before it starts, making
        # its /readyz response look like a successful evolved startup.
        runtime, gateway, sched, evolved, app = free_ports(5)
        switch.target = runtime
        worker = launch("runtime", "runtime", runtime)

        def restart_runtime():
            # Apply deployment grants for an app whose ID was assigned by
            # the public API. Keep the original port, database and identity.
            nonlocal worker
            worker.terminate()
            worker.wait(timeout=30)
            worker = launch("runtime", "runtime-reconfigured", runtime)

        def crash_runtime():
            # Kill only the fixture process. A fresh process must wait for
            # the durable lease to expire before taking over the same run.
            nonlocal worker
            if worker.poll() is not None:
                raise RuntimeError("Runtime exited before fault injection")
            worker.kill()
            if worker.wait(timeout=10) == 0:
                raise RuntimeError("Expected an abrupt Runtime termination")
            worker = launch("runtime", "runtime-after-crash", runtime)

        launch("scheduler", "scheduler", sched)
        launch("evolved", "evolved", evolved)
        if status(base(evolved) + "/internal/lamp/evolved/v1/control", data={}) != 401:
            raise RuntimeError("expected the evolution control endpoint on the evolved port")
        launch("gateway", "gateway", gateway)
        lumi = (mode + "-owner", "same-subject", lumi_id) if lumi_id else None
        bff, _ = start_app(stack, work, base(gateway), app, model, lumi=lumi)
        tokens = {}
        for handle, ticket in tickets.items():
            tokens[handle] = call(bff + "/auth/passwordless", data={"handle": handle, "bootstrap_token": ticket})["access_token"]
            call(bff + "/me", token=tokens[handle])
        version = agent_version if agent_version is not None else {
            "system_prompt": "Use the assigned tools to complete the user's task.",
            "harness_defaults": {"max_steps": 12},
            "tool_policy": {"allowed_tools": tools, "always_loaded_tools": tools},
            "sandbox_policy": "NONE",
        }
        agents = base(gateway) + "/v1/agent-api/agents"
        call(agents, token=tokens["owner"], data={"agent_id": agent_id, "archetype": "TASK_SPECIALIST",
             "visibility": "PRIVATE", "version": version})
        session = call(agents + "/" + agent_id + "/sessions", token=tokens["owner"], data={})["id"]
        yield EvolutionStack(work, dsn, base(gateway), base(runtime), base(sched), base(evolved),
                             bff, agent_id, session, tokens, restart_runtime, crash_runtime)
