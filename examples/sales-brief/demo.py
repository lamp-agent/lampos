#!/usr/bin/env python3
"""Verify a voice and screen request, confirm the local handoff and deliver a private CSV."""

import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import urllib.error
import urllib.parse
import urllib.request
from unittest.mock import patch

from websockets.sync.client import connect

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "deploy/tests"))
from golden_services import docker, services
from phase4_recovery import HTTP, ROOT, base, call, check, cluster, listen, request, status, until
from phase5_call import http_delete
from phase15_edge import change, paired_workspace

from local_model import (CHECK_ACCESS, COMMAND, DENIED, INVALID, RESPONSES, SalesModel, check_recording,
                         instruction, samples, screen, selected_month, voice)
from report import save
from sales import MONTHS, brief, digest, filename, ledger


def start(stack, work, bindings, speech):
    dsn = bindings["LAMP_TEST_POSTGRES_DSN"]
    signing_key = secrets.token_hex(32)
    sounds = {text: voice(text) for text in RESPONSES.values()}
    model = stack.enter_context(listen(SalesModel, sounds=sounds, speech=speech,
                                       frames=[], reads=[], requests=[], errors=[]))
    # Child services get only this disposable stack's settings and keys.
    stack.enter_context(patch.dict(os.environ, {
        "HOME": str(work), "PATH": os.defpath, "LAMP_TEST_VALKEY_ADDR": bindings["LAMP_TEST_VALKEY_ADDR"],
        **{key: os.environ[key] for key in ("GOMEMLIMIT", "GOMAXPROCS") if key in os.environ},
    }, clear=True))

    def configure(role, cfg, env):
        env.update(LAMP_POSTGRES_DSN=dsn, LAMP_CALL_SIGNING_KEY=signing_key,
                   LAMP_CALL_S3_ACCESS=bindings["LAMP_TEST_S3_ACCESS_KEY"],
                   LAMP_CALL_S3_SECRET=bindings["LAMP_TEST_S3_SECRET_KEY"])
        cfg["runtime_url"] = base(runtime)
        cfg["sync_call_context"] = True
        if role == "gateway":
            cfg["realtime_url"] = base(realtime)
        cfg["object_storage"] = {
            "endpoint": bindings["LAMP_TEST_S3_ENDPOINT"], "bucket": bindings["LAMP_TEST_S3_BUCKET"],
            "region": bindings["LAMP_TEST_S3_REGION"], "access_key_env": "LAMP_CALL_S3_ACCESS",
            "secret_key_env": "LAMP_CALL_S3_SECRET",
        }
        endpoints = cfg["providers"]["endpoints"]
        for name in ("asr", "tts"):
            endpoints[name] = {**endpoints["chat"], "protocol": "openai-" + name, "model": name}
        endpoints["modular"] = {"protocol": "composed_sts", "asr": "asr", "chat": "chat", "tts": "tts",
                                "max_concurrency": 2, "timeout": "2m"}
        cfg["providers"]["routes"]["dot.realtime"] = ["modular"]
        cfg["profiles"]["primary"] = {"tool_names": []}
        if role != "realtime":
            cfg["edge"] = {"enabled": True, "gateways": {"edge-test": base(gateway)}, "reconnect_grace": "15s"}
            if role == "gateway":
                cfg["edge"]["gateway_id"] = "edge-test"
            cfg["profiles"]["primary"]["tool_names"] = ["edge_read_file"]
        cfg["durable"].update(lease_ttl="120s", heartbeat_interval="4s")

    runtime, realtime, gateway, _, tickets, launch = cluster(
        stack, work, dsn, "sales-" + secrets.token_hex(4), model, configure)
    for role, label, port in [("runtime", "sales", runtime), ("realtime", "call", realtime),
                              ("gateway", "gateway", gateway)]:
        launch(role, label, port)
    front = base(gateway)
    login = front + "/v1/auth/passwordless"
    users = {name: call(login, data={"handle": name, "bootstrap_token": ticket})["access_token"]
             for name, ticket in tickets.items()}
    primary = {k: call(front + "/v1/me/bootstrap", token=v, data={})["primary_session"]["id"]
               for k, v in users.items()}
    return model, front, users["owner"], users["other"], primary["owner"]


def conversation(ws, jpeg, speech):
    ws.send(json.dumps({"type": "client.binary", "kind": "screen.frame", "mime": "image/jpeg"}))
    ws.send(jpeg)
    for i in range(0, len(speech), 19200):
        ws.send(speech[i:i + 19200])
    ws.send(bytes(28800))
    seen, captions, played = set(), {}, bytearray()
    while len(captions) < 2 or "audio.done" not in seen:
        event = json.loads(ws.recv(timeout=10))
        kind = event["type"]
        seen.add(kind)
        check(kind != "error", "call failed")
        if kind == "audio.chunk":
            check(event.get("binary") and event["sample_rate_hz"] == 24000 and event["channels"] == 1,
                  "invalid playback format")
            played.extend(ws.recv(timeout=5))
        if kind == "audio.done":
            ws.send(json.dumps({"type": "client.playback", "turn_id": event["turn_id"],
                                "played_audio_ms": len(played) // 48}))
        if kind == "transcript.final":
            check(event["role"] not in captions, "duplicate final caption")
            captions[event["role"]] = event["text"]
    check({"vad.speech_start", "vad.speech_end"} <= seen, "incomplete voice turn")
    return captions, played


def archive(front, owner, other, row):
    attrs = row["call"]
    origin = front + "/v1/realtime/calls/" + attrs["call_id"] + "/media?"
    result = {}
    for media in row["media"]:
        query = {"session_id": row["session_id"], "turn_id": attrs["turn_id"], "role": row["role"],
                 "uri": media["uri"]}
        url = origin + urllib.parse.urlencode(query)
        check(status(url, token=other) == 404, "other tenant accessed the archive")
        wrong = origin + urllib.parse.urlencode({**query, "turn_id": "unrelated"})
        check(status(wrong, token=owner) == 404, "media escaped its turn")
        with request(url, token=owner) as response:
            mime = response.headers.get_content_type()
            check(mime == media["mime"] and mime not in result, "unexpected media")
            result[mime] = response.read()
    return result


def video_call(model, front, owner, other, primary, speech, selection):
    grant = call(front + "/v1/realtime/calls", token=owner,
                 data={"mode": "VIDEO_CALL", "sync_call_context": True, "binary_audio": True})
    room = grant["call_id"]
    socket = grant["signaling_url"]
    check(socket == "/v1/realtime/calls/" + room + "/ws", "unexpected call endpoint")
    origin = front + "/v1/realtime/calls/" + room
    check(http_delete(origin, other) == 404, "cross-tenant hangup")
    before = len(model.requests)
    with connect(front.replace("http://", "ws://") + socket, proxy=None, origin=front,
                 subprotocols=["lamp.v1", "lamp.ticket." + grant["token"]],
                 open_timeout=5, close_timeout=3) as ws:
        captions, played = conversation(ws, screen(selection), speech)
        check(http_delete(origin, owner) == 204, "owner hangup failed")
    check(model.requests[before:] == ["asr", "call", "tts"], "unexpected inference on video call")
    check(captions == {"user": COMMAND, "assistant": RESPONSES[selection]}, "wrong response to the screen")
    check(played == model.sounds[captions["assistant"]], "incomplete playback")
    history = front + "/v1/sessions/" + primary + "/events"
    check(status(history, token=other) == 404, "other tenant accessed call history")

    def committed():
        rows = [r for r in call(history, token=owner) if r.get("call", {}).get("call_id") == room]
        return rows if len(rows) >= 2 else None

    user, assistant = until(committed, "committed video turn")
    check([r["role"] for r in (user, assistant)] == ["user", "assistant"], "wrong call order")
    for row in (user, assistant):
        check(row["text"] == captions[row["role"]] and row["session_id"] == primary
              and row["modality"] == "VIDEO_CALL", "archive mismatch")
    received = archive(front, owner, other, user)
    sent = archive(front, owner, other, assistant)
    check(set(received) == {"image/jpeg", "audio/wav"} and set(sent) == {"audio/wav"}, "media missing")
    check_recording(speech, samples(received["audio/wav"]))
    check(samples(sent["audio/wav"]) == played, "archived reply differs from playback")
    frame = received["image/jpeg"]
    check(digest(frame) == model.frames[-1], "archived screen differs from inference")
    month = selected_month(frame)
    check(month == selection and RESPONSES[month] == assistant["text"], "wrong visual confirmation")
    return month, user, {"screen.jpg": frame, "request.wav": received["audio/wav"], "reply.wav": sent["audio/wav"]}


def reject(action, expected=(403, 404)):
    try:
        action()
    except urllib.error.HTTPError as err:
        with err:
            check(err.code in expected, f"unexpected refusal status {err.code}")
            return
    raise AssertionError("unauthorized request succeeded")


def publish(url, token, data):
    req = urllib.request.Request(url, data=data, headers={"Authorization": "Bearer " + token,
                                                        "Content-Type": "text/csv"})
    with HTTP.open(req, timeout=10) as response:
        check(response.status == 201, "CSV publication failed")
        return json.load(response)


def deliver(front, owner, other, primary, sid, data):
    sessions = front + "/v1/agent-api/sessions/"
    url = sessions + sid + "/artifacts"
    reject(lambda: publish(url, other, data))
    artifact = publish(url, owner, data)
    check(artifact["sha256"] == digest(data) and artifact["mime_type"] == "text/csv"
          and artifact["size_bytes"] == len(data), "artifact receipt mismatch")
    aid = artifact["artifact_id"]
    end = "/" + aid + "/download"
    check(status(url + end) == 401 and status(url + end, token=other) == 404, "foreign download")
    wrong_session = sessions + primary + "/artifacts" + end
    check(status(wrong_session, token=owner) == 404, "artifact escaped its session")
    with request(url + end, token=owner) as response:
        headers = response.headers
        check(headers.get_content_type() == "text/csv" and headers.get_content_disposition() == "attachment"
              and headers.get_filename() == f"LampOS-{aid}.csv", "download metadata")
        actual = response.read()
        check(actual == data and headers["Content-Length"] == str(len(actual))
              and headers["X-Lamp-Artifact-SHA256"] == digest(actual), "download digest mismatch")
    return actual


def message(front, owner, other, model, agent, sid, text, reviewed=None):
    before = len(model.requests)
    endpoint = agent + "/messages"
    payload = {"text": text, "idempotency_key": secrets.token_hex(16)}
    if reviewed is not None:
        endpoint = front + "/v1/agent-api/call-handoffs/confirm"
        payload = reviewed
    receipt = call(endpoint, token=owner, data=payload)
    run = front + "/v1/runs/" + receipt["run_id"]
    proof = front + "/v1/agent-api/runs/" + receipt["run_id"] + "/call-handoff"
    check(status(run, token=other) == 404, "foreign run access")
    check(status(proof, token=other) == 404, "foreign handoff access")

    def finished():
        state = call(run, token=owner)["status"]
        check(state not in ("FAILED", "CANCELED", "WAITING_APPROVAL"), "edge run ended in " + state)
        return state == "COMPLETED"

    until(finished, "durable turn")
    retry = call(endpoint, token=owner, data=payload)
    check(retry["run_id"] == receipt["run_id"], "replay duplicated the run")
    history = front + "/v1/sessions/" + sid + "/events"
    check(status(history, token=other) == 404, "foreign report access")
    events = call(history, token=owner)
    revoked = text == CHECK_ACCESS
    expected = ["user", "assistant", "tool", "assistant"] + (["user", "assistant"] if revoked else [])
    check(model.requests[before:] == ["sales"] * (1 if revoked else 2), "extra inference")
    check([e["role"] for e in events] == expected and events[-2 if revoked else 0]["text"] == text,
          "unexpected durable history")
    if reviewed is None:
        check(events[-1]["run_id"] == receipt["run_id"] and status(proof, token=owner) == 404,
              "ordinary message received call provenance")
        return json.loads(events[-1]["text"]), None
    verified = call(proof, token=owner)
    check(verified == retry and verified["status"] == "COMPLETED" and
          verified["result_event_id"] == events[-1]["id"] and verified["result_seq_no"] == events[-1]["seq_no"] and
          verified["action_hash"] == reviewed["expected_action_hash"] and verified["confirmed_at"] and
          all(verified[k] == v for k, v in reviewed.items() if k != "expected_action_hash"),
          "unverified task handoff")
    return json.loads(events[-1]["text"]), {k: verified[k] for k in (
        "call_id", "turn_id", "source_session_id", "source_event_id", "source_seq_no", "modality",
        "action_hash", "confirmed_at", "agent_id", "agent_version", "session_id", "run_id",
        "status", "result_event_id", "result_seq_no")}


def read_then_revoke(work, model, front, owner, other, month, report, expected_sha, source, consent):
    """Expose exactly one approved file, in a temporary device root, until final history."""
    agent_id = "sales-reader-" + secrets.token_hex(4)
    folder = work / agent_id
    folder.mkdir()
    (folder / "lamp-edge").symlink_to(work / "lamp-edge")
    before = len(model.reads)
    edge = front + "/v1/agent-api/edge"
    with ExitStack() as stack:
        _, online, mount = paired_workspace(stack, folder, front, owner, report.parent)
        _, target = mount("up")
        check(call(edge + "/devices", token=other)["items"] == [], "foreign device listing")
        call(front + "/v1/agents", token=owner, data={
            "agent_id": agent_id, "archetype": "COMPANION", "visibility": "PRIVATE",
            "version": {"system_prompt": "Read the selected sales report once. Rank the three largest drops.",
                        "sandbox_policy": "CLIENT_EDGE",
                        "tool_policy": {"allowed_tools": ["edge_read_file"],
                                        "always_loaded_tools": ["edge_read_file"]}},
        })
        agent = front + "/v1/agents/" + agent_id
        sid = call(agent + "/sessions", token=owner, data={})["id"]
        binding = front + "/v1/agent-api/sessions/" + sid + "/edge-mount"
        reject(lambda: change(binding, other, "PUT", target))
        change(binding, owner, "PUT", target)
        try:
            api = front + "/v1/agent-api/call-handoffs"
            proposal = {"source_session_id": source["session_id"], "source_event_id": source["id"],
                        "source_seq_no": source["seq_no"], "session_id": sid, "text": instruction(month),
                        "edge_read": {"device_id": target["target_edge_device_id"],
                                      "mount_id": target["target_mount_id"], "path": report.name}}
            review = call(api + "/preview", token=owner, data=proposal)
            check(all(review[k] == v for k, v in proposal.items()) and review["agent_id"] == agent_id and
                  review["source_transcript"] == source["text"] and review["modality"] == "VIDEO_CALL" and
                  review["call_id"] == source["call"]["call_id"] and review["turn_id"] == source["call"]["turn_id"]
                  and not review.get("run_id") and len(model.reads) == before, "preview did not match the call")
            check(status(api + "/confirm", token=owner, data=proposal) == 400, "accepted without confirmation")
            proposal["expected_action_hash"] = review["action_hash"]
            check(status(api + "/confirm", token=owner, data={**proposal, "text": CHECK_ACCESS}) == 409,
                  "accepted a different instruction")
            if not consent(f"Confirm the reviewed task? {review['text']}"):
                check(not call(front + "/v1/sessions/" + sid + "/runs", token=owner), "declined task ran")
                return None, None, None
            result, handoff = message(front, owner, other, model, agent, sid, instruction(month), proposal)
        finally:
            change(edge + "/devices/" + target["target_edge_device_id"], owner, "DELETE")
            until(lambda: not online(), "device revocation", 20)
        reject(lambda: change(binding, owner, "PUT", target))
        check(message(front, owner, other, model, agent, sid, CHECK_ACCESS)[0] == DENIED,
              "revoked device still available")
        check(model.reads[before:] == [expected_sha], "report receipt was changed or duplicated")
        return sid, result, handoff


def scenario(work, bindings, seed, consent):
    # Prepare all source reports before any screen selection. Only the selected single-file
    # directory can be mounted, and only after the client has obtained consent.
    reports = {}
    for month in MONTHS:
        folder = work / f"period-{month:02}"
        folder.mkdir(mode=0o700)
        report = folder / filename(month)
        source, expected = ledger(seed, month, broken=month == 5)
        report.write_bytes(source)
        reports[month] = (report, digest(source), expected)
    cases = []
    speech = voice(COMMAND)
    with ExitStack() as stack:
        model, front, owner, other, primary = start(stack, work, bindings, speech)
        for selection in (*MONTHS, None):
            reads = len(model.reads)
            month, source, files = video_call(model, front, owner, other, primary, speech, selection)
            item = {"case": f"2026-{month:02}" if month else "no-selection", "month": month,
                    "command": COMMAND, "reply": RESPONSES[month], "device_reads": 0}
            cases.append((item, files))
            print(f"Call archived. {RESPONSES[month]}", flush=True)
            if month is None:
                item.update(status="Needs clarification", reason="No file was selected or opened.")
            elif not consent(f"Pair the temporary read-only device for {filename(month)}?"):
                item.update(status="Declined", reason="The device stayed disconnected. No report was read.")
            else:
                report, source_sha, expected = reports[month]
                sid, result, handoff = read_then_revoke(work, model, front, owner, other, month, report, source_sha,
                                                        source, consent)
                item.update(device_revoked=True)
                if handoff:
                    item.update(source_sha256=source_sha, device_reads=1, handoff=handoff)
                if not handoff:
                    item.update(status="Declined", reason="The device was disconnected before any file read.")
                elif month == 5:
                    check(result == INVALID, "incomplete ledger yielded a report")
                    item.update(status="Incomplete data",
                                reason="A channel is missing. The device was disconnected and no CSV was issued.")
                else:
                    check(result == {"rows": expected, "source_sha256": source_sha},
                          "result disagrees with independently generated regional totals")
                    files["brief.csv"] = deliver(front, owner, other, primary, sid, brief(month, result["rows"]))
                    item.update(status="Delivered", rows=result["rows"])
            check(len(model.reads) - reads == item["device_reads"] and not model.errors, "unexpected read")
            print(item["status"], flush=True)

    for report, expected_sha, _ in reports.values():
        check(list(report.parent.iterdir()) == [report] and digest(report.read_bytes()) == expected_sha,
              "workspace mutated")
    # Independent read-only audit after all writers have stopped. Compare the multiset,
    # as the same spoken request legitimately occurs in multiple call archives.
    mime = {".jpg": "image/jpeg", ".wav": "audio/wav", ".csv": "text/csv"}
    expected = [mime[Path(name).suffix] + "|" + digest(data) for _, files in cases for name, data in files.items()]
    actual = docker("exec", bindings["LAMP_TEST_PG_CONTAINER"], "psql", "-XAtq", "-U", "lamp_test",
                    "-d", "lamp_test", "-v", "ON_ERROR_STOP=1", "-c",
                    "BEGIN READ ONLY; SELECT content_type,sha256 FROM artifacts;"
                    " SELECT count(*) FROM outbox_events; COMMIT;").splitlines()
    check(actual[-1] == "0" and sorted(actual[:-1]) == sorted(expected), "unexpected delivery or artifact")
    return cases


def approve(question):
    answer = input(f"{question} [y/N] ")
    return answer.strip().lower() in {"y", "yes"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", type=int, default=2026)
    parser.add_argument("--output", type=Path, default=Path("sales-brief-output"))
    parser.add_argument("--approve-demo-read", action="store_true",
                        help="approve one read per generated demo report without prompting")
    args = parser.parse_args()
    if args.output.exists() or args.output.is_symlink() or not args.output.parent.is_dir():
        parser.error("choose a new output directory under an existing parent")
    with tempfile.TemporaryDirectory(prefix="lamp-sales-") as directory:
        work = Path(directory)
        subprocess.run(["go", "build", "-o", directory + "/", "./cmd/lamp-runtime", "./cmd/lamp-realtime",
                        "./cmd/lamp-gateway", "./cmd/lamp-edge"], cwd=ROOT, check=True)
        subprocess.run(["go", "run", "./deploy/identity", "-out", str(work / "keys")], cwd=ROOT, check=True)
        with services() as bindings:
            cases = scenario(work, bindings, args.seed, (lambda _: True) if args.approve_demo_read else approve)
    save(args.output, args.seed, cases, COMMAND)
    print(f"Open {args.output / 'index.html'} for recordings, downloads and receipts.")


if __name__ == "__main__":
    main()
