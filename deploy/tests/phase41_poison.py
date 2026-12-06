"""Kill four real Runtime processes and verify quarantine before the fifth dispatch.

Uses the same isolated PostgreSQL/Valkey environment as phase4_recovery.py.
The blocking model fixture provides a precise kill point without exhausting RAM.
"""

import contextlib
import json
import queue
import signal
import subprocess
import tempfile
import threading
from pathlib import Path

from phase4_recovery import ROOT, Model, base, call, check, cluster, database, free_ports, listen, until


class PausedModel(Model):
    def do_POST(self):
        req = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        # Look at the latest message. After quarantine the same session must
        # still admit healthy work even if earlier history contains this marker.
        if "pause-for-injected-crash" in str(req["messages"][-1]["content"]):
            self.server.entered.put(req["model"])
            self.server.release.wait(30)
            return
        self.frame({"content": "healthy"}, "stop")
        self.wfile.write(b"data: [DONE]\n\n")


def scenario(work, dsn):
    with contextlib.ExitStack() as stack:
        model = stack.enter_context(listen(PausedModel, entered=queue.Queue(), release=threading.Event()))
        stack.callback(model.release.set)

        def configure(role, cfg, env):
            cfg["durable"]["lease_ttl"] = "1500ms"
            cfg["durable"]["heartbeat_interval"] = "200ms"
            # Leave the threshold unset to exercise the shipping default.

        a, _, edge, switch, tickets, launch = cluster(stack, work, dsn, "breaker", model, configure)
        worker = launch("runtime", "worker-1", a)
        launch("gateway", "edge", edge)
        front = base(edge)
        token = call(front + "/v1/auth/passwordless", data={"handle": "owner", "bootstrap_token": tickets["owner"]})[
            "access_token"
        ]

        def submit(text):
            return call(front + "/v1/dot/messages", token=token, data={"text": text})["run_id"]

        def read(run_id):
            return call(front + "/v1/runs/" + run_id, token=token)

        run_id = submit("pause-for-injected-crash")
        epochs = []
        for i in range(4):
            check(model.entered.get(timeout=15) == f"worker-{i+1}", "wrong Runtime reached model gate")
            before = read(run_id)
            epochs.append(before["lease_epoch"])
            check(before["status"] == "RUNNING" and before["crash_takeover_count"] == i, "wrong pre-kill count")
            worker.kill()
            check(worker.wait(5) == -signal.SIGKILL, "Runtime did not die from SIGKILL")
            port = free_ports(1)[0]
            switch.target = port
            worker = launch("runtime", f"worker-{i+2}", port)

        until(lambda: read(run_id)["status"] == "QUARANTINED_POISON_PILL", "fourth takeover is quarantined")
        final = read(run_id)
        check(epochs == [1, 2, 3, 4] and final["crash_takeover_count"] == 4, "wrong durable takeover history")
        check(not final.get("lease_owner"), "quarantine retained a worker")
        healthy_id = submit("verify following work")
        until(lambda: read(healthy_id)["status"] == "COMPLETED", "healthy work in the same session completes")
        check(model.entered.empty(), "poisoned input executed on the fifth Runtime")
        print(json.dumps({"killed_epochs": epochs, "takeovers": 4, "status": final["status"], "next_run": "COMPLETED"}))


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="lamp41-breaker-") as tmp, database() as dsn:
        work = Path(tmp)
        subprocess.run(["go", "build", "-o", str(work) + "/", "./cmd/lamp-gateway", "./cmd/lamp-runtime"], cwd=ROOT, check=True)
        subprocess.run(["go", "run", "./deploy/identity", "-out", str(work / "keys")], cwd=ROOT, check=True)
        scenario(work, dsn)
