"""Two leased runtime processes finish one public Agent API turn across SIGKILL."""
import contextlib
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import tempfile
import threading
import urllib.parse
import uuid

from phase4_recovery import ROOT, Model, base, call, check, cluster, database, listen, request, status
from phase17_canvas_media import tool_payload
from phase41_crash import EffectServer, PREFIX, at_status, decision


SKILL = "lamp-research-report"
WRITE, READ = "write_note", "checkpoint_read"
TOOLS = ["load_skills", "run_tool_script", PREFIX + WRITE, PREFIX + READ]
DATA = "0123456789" * 1024
SCRIPT = """const write = tools.mcp_local__write_note({});
if (write.status !== 'ARTIFACT') throw Error('missing persisted write receipt');
const read = tools.mcp_local__checkpoint_read({}).content[0].text;
return {write: write.artifact_uri, read: read, data: '0123456789'.repeat(1024)};"""


class CognitiveEffects(EffectServer):
    def tool_result(self, name, count):
        result = super().tool_result(name, count)
        if name == WRITE:
            result["content"][0]["text"] += "|" + DATA
        return result


def wire_prefix(raw):
    """Retain the original serialized system message and tool schema array, in wire order."""
    decoder = json.JSONDecoder()
    prefix = []
    offset = 1
    while offset < len(raw):
        key, end = decoder.raw_decode(raw, offset)
        start = end + 1
        _, end = decoder.raw_decode(raw, start)
        if key == "messages":
            first = start + 1
            message, stop = decoder.raw_decode(raw, first)
            check(message["role"] == "system", "model prefix lacks its leading system message")
            prefix.append((key, raw[first:stop].encode()))
        elif key == "tools":
            prefix.append((key, raw[start:end].encode()))
        if raw[end] == "}":
            break
        offset = end + 1
    check(len(prefix) == 2, "model wire request lacks the full static prefix")
    return prefix


class CognitiveModel(Model):
    def do_POST(self):
        raw = self.rfile.read(int(self.headers["Content-Length"])).decode()
        body = json.loads(raw)
        self.server.calls.append((body, wire_prefix(raw)))
        step = len(self.server.calls)
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        if step == 1:
            calls = [("guide", "load_skills", {"skills": [{"skill_name": SKILL}]}),
                     ("premature", PREFIX + WRITE, {})]
        elif step == 2:
            calls = [("script", "run_tool_script", {"script": SCRIPT})]
        else:
            calls = []
        if calls:
            self.frame({"tool_calls": [{"index": i, "id": ident, "type": "function",
                        "function": {"name": name, "arguments": json.dumps(args)}}
                        for i, (ident, name, args) in enumerate(calls)]}, "tool_calls")
        else:
            self.frame({"content": "completed cognitive recovery"}, "stop")
        self.wfile.write(b"data: [DONE]\n\n")


def scenario(work, dsn):
    mode = "cognition-" + uuid.uuid4().hex[:12]
    with contextlib.ExitStack() as stack:
        model = stack.enter_context(listen(CognitiveModel, calls=[]))
        effects = stack.enter_context(listen(CognitiveEffects, names=[WRITE, READ], gate=READ, received=[],
                    lock=threading.Lock(), accepted=threading.Event(), release=threading.Event()))
        stack.callback(effects.release.set)

        def configure(role, cfg, env):
            # Authenticate the two isolated fixture users at the real gateway.
            # The crash exercise can outlive a host clock correction, so use
            # the gateway's provisioned principal contract for its human actors.
            grants = cfg.pop("passwordless_bootstrap")
            if role == "gateway":
                cfg["principals"] = [{key: grant[key] for key in ("tenant_id", "user_id", "token_env")}
                                     for grant in grants]
            cfg["profiles"]["primary"] = {"tool_names": TOOLS, "skill_names": [SKILL], "code_mode_enabled": True,
                                         "max_steps": 8}
            cfg["mcp"] = [{"name": "local", "url": base(effects.server_port), "transport": "streamable_http",
                "grants": [{"tenant_id": mode + "-owner", "user_id": "same-subject", "tools": [WRITE, READ]}],
                "tool_effects": {WRITE: "EXTERNAL_MUTATION", READ: "READ_ONLY"}}]
            cfg["object_storage"] = {"access_key_env": "LAMP_TEST_S3_ACCESS_KEY", "secret_key_env": "LAMP_TEST_S3_SECRET_KEY",
                **{field: os.environ["LAMP_TEST_S3_" + field.upper()] for field in ("endpoint", "bucket", "region")}}
            env.update({key: os.environ[key] for key in ("LAMP_TEST_S3_ACCESS_KEY", "LAMP_TEST_S3_SECRET_KEY")})

        a, b, edge, switch, users, launch = cluster(stack, work, dsn, mode, model, configure)
        original = launch("runtime", "node-a", a)
        launch("gateway", "edge", edge)
        gateway = base(edge)
        owner = users["owner"]
        call(gateway + "/v1/me/bootstrap", token=owner, data={})
        api = gateway + "/v1/agent-api"
        seed = call(api + "/agents/deep-researcher", token=owner)
        mount = next(s for s in seed["version"]["mounted_skills"] if s["skill_name"] == SKILL)
        agent = "cognitive-companion"
        call(api + "/agents", token=owner, data={"agent_id": agent, "archetype": "COMPANION", "visibility": "PRIVATE",
            "version": {"system_prompt": "Apply the report guidance before writing a note.", "mounted_skills": [mount],
                        "harness_defaults": {"max_steps": 8, "code_mode_enabled": True}, "sandbox_policy": "NONE",
                        "tool_policy": {"allowed_tools": TOOLS, "allowed_mcp_servers": ["local"]}}})
        endpoint = api + "/agents/" + agent
        call(endpoint + "/sessions", token=owner, data={})
        submitted = call(endpoint + "/messages", token=owner, data={"text": "Write one note and verify its complete report.",
                         "idempotency_key": uuid.uuid4().hex})
        run_id, sid = submitted["run_id"], submitted["session_id"]
        run_url = gateway + "/v1/runs/" + run_id
        proposed = at_status(run_url, owner, "WAITING_APPROVAL")["interaction"]
        check(len(model.calls) == 2 and not effects.received and proposed["tool_name"] == PREFIX + WRITE,
              "business mutation escaped the skill barrier or ran before nested approval")
        second = model.calls[1][0]["messages"]
        replies = {m["tool_call_id"]: m["content"] for m in second if m["role"] == "tool"}
        check("DEFERRED_FOR_SKILL_GUIDANCE" in str(replies.get("premature")) and
              "Gather the findings" in str(replies.get("guide")), "deferred mutation or authenticated SKILL.md guidance missing")
        call(api + "/runs/" + run_id + "/hitl", data=decision(proposed), token=owner)
        check(effects.accepted.wait(12), "nested read never reached the controlled MCP endpoint")
        first = call(run_url, token=owner)
        check(first["phase"] == "TOOL_DISPATCHING" and first["status"] == "RUNNING" and first["lease_owner"],
              "original worker lost its lease before the controlled crash")
        check([n for n, _ in effects.received] == [WRITE, READ], "unexpected pre-crash effect sequence")
        original.kill()
        code = original.wait(5)
        check(code == -signal.SIGKILL if os.name == "posix" else code != 0, "test worker survived process termination")
        effects.release.set()
        switch.target = b
        launch("runtime", "node-b", b)
        done = at_status(run_url, owner, "COMPLETED")
        check(done["lease_epoch"] == first["lease_epoch"] + 1 and done["crash_takeover_count"] == 1,
              "completion did not cross exactly one expired lease")
        calls = model.calls
        check([body["model"] for body, _ in calls] == ["node-a", "node-a", "node-b"],
              "crash replay duplicated a model checkpoint or used the wrong replica")
        check(all(prefix == calls[0][1] for _, prefix in calls), "static provider prefix bytes changed across steps or takeover")
        def key(seq):
            encoded = json.dumps(["lamp-code-v1", run_id, 2, "script", seq], separators=(",", ":"))
            return hashlib.sha256(encoded.encode()).hexdigest()
        check(effects.received == [(WRITE, key(1)), (READ, key(2)), (READ, key(2))],
              "write repeated, read replay lost its operation key, or script reordered its calls")
        outer = next(m for m in calls[-1][0]["messages"] if m.get("tool_call_id") == "script")
        ref = tool_payload(outer["content"], "artifact_uri")
        check(ref and ref["status"] == "ARTIFACT" and ref["size_bytes"] > 8192 and DATA not in str(outer),
              "large script result was not replaced with its artifact receipt")
        artifact = api + "/sessions/" + sid + "/artifacts/" + ref["artifact_uri"].removeprefix("artifact://")
        metadata = call(artifact, token=owner)
        link = call(artifact + "/access", token=owner)
        check(status(artifact + "/access", token=users["other"]) in (403, 404), "another tenant obtained artifact access")
        with request(urllib.parse.urljoin(gateway, link["url"])) as response:
            content = response.read()
        check(metadata["sha256"] == hashlib.sha256(content).hexdigest() and len(content) == ref["size_bytes"],
              "artifact bytes differ from the committed artifact receipt")
        report = json.loads(content)["value"]
        check(report["read"] == "checkpoint_read-2" and report["data"] == DATA, "rescued read or report payload changed")
        # The first worker could reach checkpoint_read only after storing the large
        # mutation receipt. Follow that same receipt through the newly leased worker.
        check(report["write"].startswith("artifact://"), "missing pre-crash mutation artifact")
        source = api + "/sessions/" + sid + "/artifacts/" + report["write"].removeprefix("artifact://")
        original_ref = call(source, token=owner)
        source_link = call(source + "/access", token=owner)
        with request(urllib.parse.urljoin(gateway, source_link["url"])) as response:
            original_bytes = response.read()
        check(len(original_bytes) > 8192 and hashlib.sha256(original_bytes).hexdigest() == original_ref["sha256"] and
              json.loads(original_bytes)["content"][0]["text"] == "write_note-1|" + DATA,
              "pre-crash artifact did not retain the exact mutation receipt")
        print(json.dumps({"model_workers": [body["model"] for body, _ in calls], "lease_epochs": [first["lease_epoch"], done["lease_epoch"]],
                          "mutations": 1, "read_attempts": 2, "pre_crash_bytes": len(original_bytes), "artifact_bytes": len(content),
                          "prefix_sha256": hashlib.sha256(b"".join(v for _, v in calls[0][1])).hexdigest()}), flush=True)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="lamp-golden-cognition-") as temp, database() as dsn:
        work = Path(temp)
        for role in ("runtime", "gateway"):
            name = "lamp-" + role + (".exe" if os.name == "nt" else "")
            binary = Path(os.environ["LAMP_GOLDEN_BIN_DIR"]) / name
            try:
                os.link(binary, work / name)
            except OSError:
                shutil.copy2(binary, work / name)
        subprocess.run(["go", "run", "./deploy/identity", "-out", str(work / "keys")], cwd=ROOT, check=True)
        scenario(work, dsn)
