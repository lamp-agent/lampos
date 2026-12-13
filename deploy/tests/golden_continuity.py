"""Follow one owner's scheduled messages, corrected memory, paired device and interrupted call."""

import contextlib
import json
import os
from pathlib import Path
import queue
import secrets
import subprocess
import tempfile
import urllib.error
import uuid

from websockets.sync.client import connect

from phase4_recovery import ROOT, base, call, check, cluster, database, free_ports, listen, start, status, until
from phase5_call import Inference, INPUT_PCM, OUTPUT_PCM, http_delete
from phase12_paas import table_count
from phase15_edge import change, device_read_receipt, paired_workspace


ALERT = "The reminder is ready."
OLD, NEW = "My preferred station is Oak.", "My preferred station is Elm."
SPOKEN = "Continue from the device receipt."
VOICE = "First words are audible. Unheard ending stays private."


def content(message):
    value = message.get("content")
    if isinstance(value, list):
        return " ".join(p.get("text", "") for p in value)
    return value or ""


class ContinuityModel(Inference):
    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        if self.path == "/v1/audio/transcriptions":
            check(INPUT_PCM in body, "microphone waveform missing in ASR")
            self.reply("application/json", json.dumps({"text": SPOKEN}).encode())
            return
        q = json.loads(body)
        if self.path == "/v1/audio/speech":
            try:
                self.reply("application/octet-stream", OUTPUT_PCM)
            except (BrokenPipeError, ConnectionResetError):
                # The realtime process cancels pending synthesis when playback is interrupted.
                pass
            return
        if self.path != "/v1/chat/completions":
            self.send_error(404)
            return
        messages = q["messages"]
        last = messages[-1]
        text = content(last)
        proposal = None
        if "Extract durable personal facts" in content(messages[0]):
            evidence = json.loads(text)
            facts = [row["user_text"] for row in evidence["events"]]
            ops = []
            if NEW in facts:
                old = next(row for row in evidence["candidates"] if row["Fact"] == OLD)
                ops.append({"type": "SUPERSEDE_FACT", "target_memory_id": old["ID"],
                            "scope": old["Scope"], "content": NEW, "reason": "owner correction"})
            elif OLD in facts:
                ops.append({"type": "ADD_FACT", "scope": "AGENT_SCOPED", "content": OLD})
            answer = json.dumps({"operations": ops})
        elif last["role"] == "tool":
            self.server.tools.put(text)
            answer = "Device read completed."
        elif "QUIET_CHECK" in text:
            proposal = ("suppress_proactive_output", {"reason": "No actionable change."})
            answer = "Private deliberation."
        elif "ALERT_CHECK" in text:
            answer = ALERT
        elif text in ("Read mounted nonce.", "Read unshared alias."):
            path = "nonce.txt" if text == "Read mounted nonce." else "private-alias"
            proposal = ("edge_read_file", {"path": path})
            answer = ""
        elif text == SPOKEN:
            self.server.voice.put(messages)
            answer = VOICE
        else:
            answer = "Recorded."
        if not q.get("stream"):
            result = {"choices": [{"index": 0, "message": {"role": "assistant", "content": answer},
                                   "finish_reason": "stop"}]}
            self.reply("application/json", json.dumps(result).encode())
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        if proposal:
            if answer:
                self.frame({"content": answer})
            name, args = proposal
            self.frame({"tool_calls": [{"id": uuid.uuid4().hex, "index": 0, "type": "function",
                        "function": {"name": name, "arguments": json.dumps(args)}}]}, "tool_calls")
        else:
            self.frame({"content": answer}, "stop")
        self.wfile.write(b"data: [DONE]\n\n")


def message(front, owner, agent, text):
    submission = {"text": text, "idempotency_key": uuid.uuid4().hex}
    def submit():
        try:
            return call(front + "/v1/agents/" + agent + "/messages", token=owner, data=submission)
        except urllib.error.HTTPError as err:
            # Idle weaving can hold this session between the previous turn and admission.
            if err.code != 409:
                raise
            err.close()
            return None
    admitted = until(submit, "admission after idle maintenance", 30)
    def completed():
        run = call(front + "/v1/runs/" + admitted["run_id"], token=owner)
        check(run["status"] in ("QUEUED", "RUNNING", "COMPLETED"), "turn ended with " + run["status"])
        return run["status"] == "COMPLETED"
    until(completed, "durable user turn", 40)


def scheduled(front, owner, dsn, session):
    triggers = front + "/v1/agent-api/triggers"
    history = front + "/v1/sessions/" + session + "/events"
    original = call(history, token=owner)
    for quiet in (True, False):
        trigger = call(triggers, token=owner, data={"session_id": session, "agent_id": "dot-default",
            "kind": "EVENT_STREAM", "instruction": "QUIET_CHECK" if quiet else "ALERT_CHECK",
            "coalesce_window_ms": 100, "max_batch_size": 1})
        event = {"external_event_id": uuid.uuid4().hex, "payload": {"observed": True}}
        url = triggers + "/" + trigger["id"] + "/events"
        call(url, token=owner, data=event)
        check(call(url, token=owner, data=event)["duplicate"], "duplicate ingress scheduled another firing")
        terminal = "COMPLETED_SUPPRESSED" if quiet else "COMPLETED"
        firing = (" FROM trigger_firings f JOIN agent_runs r ON r.id=f.run_id"
                  f" WHERE r.session_id='{session}' AND f.trigger_id='{uuid.UUID(trigger['id'])}'"
                  f" AND r.origin='PROACTIVE_EVENT_BATCH' AND r.status='{terminal}'")
        until(lambda: table_count(dsn, "SELECT count(*)" + firing) == 1, "committed " + terminal, 30)
        rows = call(history, token=owner)
        if quiet:
            check(rows == original, "suppression published into shared conversation")
        else:
            check(len(rows) == len(original) + 1 and rows[-1]["role"] == "assistant"
                  and rows[-1]["text"] == ALERT and rows[-1].get("personal_pulse") is True
                  and "tool" not in rows[-1], "actionable trigger lost its inbox identity or exposed private metadata")
        count = table_count(dsn, "SELECT count(*) FROM run_stream_events WHERE run_id IN (SELECT r.id"
                            + firing + ") AND event_type='turn.completed'")
        check(count == int(not quiet), "incorrect visible completion count")


def weave(front, owner, dsn, session):
    message(front, owner, "dot-default", OLD)
    scope = f"source_session_id='{session}' AND agent_id='dot-default' AND scope='AGENT_SCOPED'"
    until(lambda: table_count(dsn, f"SELECT count(*) FROM memories WHERE {scope} AND content='{OLD}'"
                              " AND superseded_at IS NULL") == 1, "scheduler's first active fact", 40)
    message(front, owner, "dot-default", NEW)
    until(lambda: table_count(dsn, "SELECT count(*) FROM memories a JOIN memories b ON a.superseded_by_id=b.id"
        f" WHERE a.source_session_id='{session}' AND b.source_session_id=a.source_session_id"
        f" AND a.dot_id=b.dot_id AND a.agent_id=b.agent_id AND a.content='{OLD}' AND b.content='{NEW}'"
        " AND a.valid_from<=a.superseded_at AND a.superseded_at=b.valid_from AND b.superseded_at IS NULL"
        " AND a.source_end_seq<b.source_start_seq") == 1, "evidence-linked temporal supersession", 40)


def device_read(stack, work, front, owner, other, model):
    worktree = work / "selected"
    worktree.mkdir()
    nonce, private = secrets.token_hex(20), secrets.token_hex(20)
    (worktree / "nonce.txt").write_text(nonce)
    outside = work / "unshared"
    outside.write_text(private)
    (worktree / "private-alias").symlink_to(outside)
    _, _, online = paired_workspace(stack, work, front, owner, worktree)
    _, target = online("online")
    agent = "device-reader"
    call(front + "/v1/agents", token=owner, data={"agent_id": agent, "archetype": "COMPANION",
         "visibility": "PRIVATE", "version": {"system_prompt": "Read the named workspace fixture.",
         "sandbox_policy": "CLIENT_EDGE", "tool_policy": {"allowed_tools": ["edge_read_file"],
         "always_loaded_tools": ["edge_read_file"]}}})
    room = call(front + "/v1/agents/" + agent + "/sessions", token=owner, data={})["id"]
    change(front + "/v1/agent-api/sessions/" + room + "/edge-mount", owner, "PUT", target)
    check(call(front + "/v1/agent-api/edge/devices", token=other)["items"] == [], "foreign device visible")
    message(front, owner, agent, "Read mounted nonce.")
    receipt = device_read_receipt(model.tools.get(timeout=5))
    check(receipt["text"] == nonce and not receipt["truncated"], "wrong bytes from selected workspace")
    message(front, owner, agent, "Read unshared alias.")
    denied = device_read_receipt(model.tools.get(timeout=5))
    check(private not in str(denied) and denied.get("category") == "POLICY_VIOLATION"
          and denied.get("status") == "ERROR", "unshared file did not produce a policy refusal")
    return receipt["text"]


def interrupt_call(front, owner, other, session, model, receipt):
    message(front, owner, "dot-default", "My paired device returned " + receipt)
    grant = call(front + "/v1/realtime/calls", token=owner,
                 data={"mode": "VOICE_ONLY", "sync_call_context": True, "binary_audio": True})
    history = front + "/v1/sessions/" + session + "/events"
    check(status(history, token=other) == 404, "foreign caller read shared history")
    with connect(front.replace("http://", "ws://") + grant["signaling_url"], origin=front, proxy=None,
                 subprotocols=["lamp.v1", "lamp.ticket." + grant["token"]], close_timeout=3) as ws:
        ws.send(INPUT_PCM)
        ws.send(bytes(28_800))
        turn = ""
        cleared = False
        samples = bytearray()
        while True:
            frame = json.loads(ws.recv(timeout=15))
            if frame["type"] == "audio.chunk":
                pcm = ws.recv(timeout=5)
                check(isinstance(pcm, bytes) and pcm, "missing PCM after audio header")
                samples.extend(pcm)
                check((OUTPUT_PCM * 2).startswith(samples), "unexpected synthesized PCM")
                if not turn and len(samples) >= 50 * 48:
                    turn = frame["turn_id"]
                    ws.send(json.dumps({"type": "client.barge_in", "turn_id": turn, "played_audio_ms": 50}))
            if frame["type"] == "server.audio.clear":
                cleared = frame["turn_id"] == turn
            if frame["type"] == "transcript.final" and frame.get("role") == "assistant":
                heard = frame["text"]
                prefix = heard.removesuffix("[interrupted]").strip()
                check(cleared and turn and frame["turn_id"] == turn and heard.endswith("[interrupted]")
                      and prefix and VOICE.startswith(prefix) and "Unheard" not in heard,
                      "interruption did not retain only the spoken prefix")
                break
        def synced():
            rows = [r for r in call(history, token=owner) if r.get("call", {}).get("call_id") == grant["call_id"]]
            return rows if len(rows) >= 2 else None
        rows = until(synced, "interrupted final synchronized from media process")
        check([r["role"] for r in rows] == ["user", "assistant"] and rows[0]["text"] == SPOKEN
              and rows[1]["text"] == heard and rows[1]["call"]["turn_id"] == turn
              and all(r["session_id"] == session and r["modality"] == "AUDIO_CALL" for r in rows),
              "primary history disagrees with client playback")
        inputs = model.voice.get(timeout=5)
        check(any(m["role"] == "assistant" and ALERT in content(m) for m in inputs)
              and all(any(m["role"] == "user" and marker in content(m) for m in inputs[:-1])
                      for marker in (receipt, NEW)), "voice missed primary history")
        check(http_delete(front + "/v1/realtime/calls/" + grant["call_id"], owner) == 204, "call close failed")


def scenario(work, dsn):
    with contextlib.ExitStack() as stack:
        model = stack.enter_context(listen(ContinuityModel, tools=queue.Queue(), voice=queue.Queue()))
        scheduler = free_ports(1)[0]
        sign = secrets.token_hex(32)
        def configure(role, cfg, env):
            cfg.update(runtime_url=base(runtime), realtime_url=base(realtime), scheduler_url=base(scheduler))
            cfg["profiles"]["primary"] = {"tool_names": ["edge_read_file", "search_memory"]}
            cfg["edge"] = {"enabled": True, "gateways": {"continuity": base(gateway)}}
            if role == "gateway":
                cfg["edge"]["gateway_id"] = "continuity"
            cfg["durable"].update(lease_ttl="45s", heartbeat_interval="2s")
            env.update(LAMP_POSTGRES_DSN=dsn, LAMP_CALL_SIGNING_KEY=sign)
            for key in ("ACCESS_KEY", "SECRET_KEY"):
                env["LAMP_CALL_S3_" + key] = os.environ["LAMP_TEST_S3_" + key]
            cfg["object_storage"] = {"endpoint": os.environ["LAMP_TEST_S3_ENDPOINT"],
                "bucket": os.environ["LAMP_TEST_S3_BUCKET"], "region": os.environ["LAMP_TEST_S3_REGION"],
                "access_key_env": "LAMP_CALL_S3_ACCESS_KEY", "secret_key_env": "LAMP_CALL_S3_SECRET_KEY"}
            eps = cfg["providers"]["endpoints"]
            for name in ("asr", "tts"):
                eps[name] = {**eps["chat"], "protocol": "openai-" + name, "model": name}
            eps["voice"] = {"protocol": "composed_sts", "asr": "asr", "chat": "chat", "tts": "tts",
                            "max_concurrency": 2, "timeout": "2m"}
            cfg["providers"]["routes"]["dot.realtime"] = ["voice"]
        runtime, realtime, gateway, _, tickets, launch = cluster(stack, work, dsn, "continuity", model, configure)
        scheduler_env = {**os.environ, **dict(row.split("=", 1) for row in
            (work / "keys/scheduler.env").read_text().splitlines()), "LAMP_POSTGRES_DSN": dsn,
            "LAMP_VALKEY_URL": "redis://" + os.environ["LAMP_TEST_VALKEY_ADDR"] + "/0",
            "LAMP_IDENTITY_JWKS_FILE": str(work / "keys/jwks.json")}
        start(stack, work, "scheduler", "scheduler", {"scheduler": {"listen": f"127.0.0.1:{scheduler}",
            "poll_interval": "80ms", "memory_weave_idle_after": "200ms"}}, scheduler_env)
        for role, port in (("runtime", runtime), ("realtime", realtime), ("gateway", gateway)):
            launch(role, role, port)
        front = base(gateway)
        users = {k: call(front + "/v1/auth/passwordless", data={"handle": k, "bootstrap_token": ticket})
                 ["access_token"] for k, ticket in tickets.items()}
        owner, other = users["owner"], users["other"]
        session = str(uuid.UUID(call(front + "/v1/me/bootstrap", token=owner, data={})["primary_session"]["id"]))
        call(front + "/v1/me/bootstrap", token=other, data={})
        scheduled(front, owner, dsn, session)
        weave(front, owner, dsn, session)
        receipt = device_read(stack, work, front, owner, other, model)
        interrupt_call(front, owner, other, session, model, receipt)
        print("Passed scheduled suppression/delivery, temporal supersession, rooted device read and shared voice interruption.")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="lamp-continuity-") as directory, database() as dsn:
        work = Path(directory)
        roles = ("gateway", "runtime", "scheduler", "realtime", "edge")
        if bin_dir := os.environ.get("LAMP_GOLDEN_BIN_DIR"):
            for role in roles:
                (work / ("lamp-" + role)).symlink_to(Path(bin_dir).resolve() / ("lamp-" + role))
        else:
            subprocess.run(["go", "build", "-o", directory + "/", *("./cmd/lamp-" + r for r in roles)],
                           cwd=ROOT, check=True)
        subprocess.run(["go", "run", "./deploy/identity", "-out", str(work / "keys")], cwd=ROOT, check=True)
        scenario(work, dsn)
