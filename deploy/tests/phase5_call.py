"""Exercise public and private audio calls across signed Gateway, Realtime and Runtime.

Run on Linux with websockets==15.0.1, the PostgreSQL/Valkey variables documented
in phase4_recovery.py, and LAMP_TEST_S3_{ENDPOINT,BUCKET,REGION,ACCESS_KEY,SECRET_KEY}
pointing at a disposable test bucket. Local ASR/VLM/TTS fixtures record inference
inputs; the service RPCs, media transport, storage and playback acks are real.
"""

import contextlib
import io
import json
import math
import os
import secrets
import struct
import subprocess
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
import wave
from pathlib import Path

from websockets.exceptions import InvalidStatus
from websockets.sync.client import connect

from phase4_recovery import HTTP, ROOT, Model, base, call, check, cluster, database, listen, request, status, until


INPUT_PCM = b"".join(
    struct.pack("<h", int(16000 * math.sin(2 * math.pi * 700 * i / 24000)))
    for i in range(4800)
)    # 200 ms, 24 kHz mono signed PCM16 speech-band tone
OUTPUT_PCM = b"\xb0\x04\x50\xfb" * 1200   # 100 ms
SPOKEN = ("shared spoken one", "shared spoken two", "private spoken one", "private spoken two")


class Inference(Model):
    def reply(self, mime, body):
        self.send_response(200)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        if self.path == "/v1/audio/transcriptions":
            check(b"RIFF" in body and b"WAVE" in body and INPUT_PCM in body, "ASR got the wrong waveform")
            n = len(self.server.asr)
            self.server.asr.append(SPOKEN[n])
            self.reply("application/json", json.dumps({"text": SPOKEN[n]}).encode())
            return
        q = json.loads(body)
        if self.path == "/v1/audio/speech":
            check(q["response_format"] == "pcm", "wrong TTS output format")
            self.server.tts.append(q["input"])
            # Make TTFA visible at millisecond resolution even on loopback.
            time.sleep(0.02)
            self.reply("application/octet-stream", OUTPUT_PCM)
            return
        if self.path != "/v1/chat/completions":
            self.send_error(404)
            return
        self.server.chats.append(q["messages"])
        user = q["messages"][-1]["content"]
        if isinstance(user, list):
            user = " ".join(part["text"] for part in user if part.get("type") == "text")
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        self.frame({"content": "Reply to " + user + "."}, "stop")
        self.wfile.write(b"data: [DONE]\n\n")


def http_delete(url, token):
    req = urllib.request.Request(url, method="DELETE", headers={"Authorization": "Bearer " + token})
    try:
        with HTTP.open(req, timeout=5) as response:
            return response.status
    except urllib.error.HTTPError as e:
        with e:
            return e.code


def speak(ws, expected, before_seal=None):
    ws.send(INPUT_PCM)
    if before_seal is not None:
        before_seal()
    ws.send(bytes(28_800))  # 600 ms of silence to seal the VAD turn.
    user, assistant, samples, seen = "", "", bytearray(), set()
    while not (assistant and user and "audio.done" in seen):
        raw = ws.recv(timeout=10)
        check(isinstance(raw, str), "unexpected binary frame without its audio header")
        frame = json.loads(raw)
        kind = frame["type"]
        seen.add(kind)
        if kind == "audio.chunk":
            check(frame.get("binary") and frame["sample_rate_hz"] == 24000 and frame["channels"] == 1,
                  "unexpected output audio format")
            data = ws.recv(timeout=5)
            check(isinstance(data, bytes), "expected binary PCM")
            samples.extend(data)
        if kind == "audio.done":
            check(samples == OUTPUT_PCM, "the client did not receive the synthesized waveform")
            ws.send(json.dumps({"type": "client.playback", "turn_id": frame["turn_id"],
                                "played_audio_ms": len(samples) // 48}))
        if kind == "transcript.final":
            if frame["role"] == "user":
                user = frame["text"]
            elif frame["role"] == "assistant":
                assistant = frame["text"]
    check(user == expected and assistant == "Reply to " + user + ".", "caption or playback mismatch")
    check({"vad.speech_start", "vad.speech_end", "transcript.delta"} <= seen, str(seen))
    return len(samples)


def text_turn(front, token, text):
    submitted = call(front + "/v1/dot/messages", token=token,
                     data={"text": text, "idempotency_key": uuid.uuid4().hex})
    path = front + "/v1/runs/" + submitted["run_id"]

    def finished():
        state = call(path, token=token)
        check(state["status"] in ("QUEUED", "RUNNING", "COMPLETED"), str(state))
        return state["status"] == "COMPLETED"
    until(finished, "completed text turn")


def check_archive(front, owner, other, row):
    attrs = row["call"]
    query = {"session_id": row["session_id"], "turn_id": attrs["turn_id"], "role": row["role"],
             "uri": row["media"][0]["uri"]}
    origin = front + "/v1/realtime/calls/" + attrs["call_id"] + "/media?"
    url = origin + urllib.parse.urlencode(query)
    check(status(url, token=other) == 404, "other tenant read the scoped audio object")
    wrong_turn = {**query, "turn_id": "unrelated-turn"}
    check(status(origin + urllib.parse.urlencode(wrong_turn), token=owner) == 404, "object escaped its turn")
    with request(url, token=owner) as response:
        check(response.headers.get_content_type() == "audio/wav", "incorrect archived media type")
        with wave.open(io.BytesIO(response.read()), "rb") as wav:
            check(wav.getnchannels() == 1 and wav.getsampwidth() == 2 and wav.getframerate() == 24000,
                  "archived WAV header disagrees with the media session")
            pcm = wav.readframes(wav.getnframes())
    if row["role"] == "assistant":
        check(pcm == OUTPUT_PCM, "archived assistant waveform differs from played PCM")
    else:
        before, speech, after = pcm.partition(INPUT_PCM)
        check(speech == INPUT_PCM and not any(before) and not any(after), "archived microphone waveform changed")


def scenario(work, dsn):
    with contextlib.ExitStack() as stack:
        model = stack.enter_context(listen(Inference, chats=[], asr=[], tts=[]))
        signing_key = secrets.token_hex(32)

        def configure(role, cfg, env):
            env.update(LAMP_VALKEY_URL="redis://" + os.environ["LAMP_TEST_VALKEY_ADDR"] + "/0",
                       LAMP_CALL_SIGNING_KEY=signing_key)
            if role != "gateway":
                env["LAMP_POSTGRES_DSN"] = dsn
            if role == "runtime":
                cfg["telemetry"] = {"exporter": "memory"}
            if role == "gateway":
                cfg["realtime_url"] = base(realtime)
            cfg["runtime_url"] = base(runtime)
            cfg["sync_call_context"] = True
            env["LAMP_CALL_S3_ACCESS"] = os.environ["LAMP_TEST_S3_ACCESS_KEY"]
            env["LAMP_CALL_S3_SECRET"] = os.environ["LAMP_TEST_S3_SECRET_KEY"]
            cfg["object_storage"] = {
                "endpoint": os.environ["LAMP_TEST_S3_ENDPOINT"], "bucket": os.environ["LAMP_TEST_S3_BUCKET"],
                "region": os.environ.get("LAMP_TEST_S3_REGION", "us-east-1"),
                "access_key_env": "LAMP_CALL_S3_ACCESS", "secret_key_env": "LAMP_CALL_S3_SECRET",
            }
            endpoints = cfg["providers"]["endpoints"]
            for name in ("asr", "tts"):
                endpoints[name] = {**endpoints["chat"], "protocol": "openai-" + name, "model": name}
            endpoints["modular"] = {"protocol": "composed_sts", "asr": "asr", "chat": "chat", "tts": "tts",
                                    "max_concurrency": 2, "timeout": "2m"}
            cfg["providers"]["routes"]["dot.realtime"] = ["modular"]
            cfg["profiles"]["primary"] = {"tool_names": []}

        runtime, realtime, edge, _, tickets, launch = cluster(stack, work, dsn, "call-" + uuid.uuid4().hex, model, configure)
        launch("runtime", "runtime", runtime)
        launch("realtime", "media", realtime)
        launch("gateway", "edge", edge)
        front = base(edge)
        users = {k: call(front + "/v1/auth/passwordless", data={"handle": k, "bootstrap_token": v})["access_token"]
                 for k, v in tickets.items()}
        owner, other = users["owner"], users["other"]
        other_grant = call(front + "/v1/realtime/calls", token=other, data={"mode": "VOICE_ONLY"})
        primary = call(front + "/v1/me/bootstrap", data={}, token=owner)["primary_session"]["id"]
        history = front + "/v1/sessions/" + primary + "/events"
        text_turn(front, owner, "before shared call")
        before_speech = call(history, token=owner)

        def check_speech_prewarm():
            # Hold the utterance open so neither final ASR nor the model
            # response can account for the runtime's window hydration.
            def warmed():
                with request(base(runtime) + "/metrics") as response:
                    return b'lamp_speculative_prewarm_total{outcome="hit",stage="window"} 1\n' in response.read()

            until(warmed, "speech-start prewarm in the separate runtime")
            check(not model.asr and len(model.chats) == 1 and not model.tts, "prewarm triggered inference")
            check(call(history, token=owner) == before_speech, "prewarm changed canonical history")

        evidence = []
        shared_id = None
        for sync in (True, False):
            grant = call(front + "/v1/realtime/calls", token=owner,
                         data={"mode": "VOICE_ONLY", "sync_call_context": sync, "binary_audio": True})
            room = grant["call_id"]
            socket = grant["signaling_url"]
            check(socket == "/v1/realtime/calls/" + room + "/ws", "call bypassed the public Gateway")
            origin = front + "/v1/realtime/calls/" + room
            check(status(history, token=other) == 404 and http_delete(origin, other) == 404,
                  "cross-tenant history access or room cancellation succeeded")
            check(status(front + socket, token=other) == 401, "unrelated user token admitted to call stream")
            ws_url = front.replace("http://", "ws://") + socket
            try:
                with connect(ws_url, proxy=None, origin=front, open_timeout=5,
                             subprotocols=["lamp.v1", "lamp.ticket." + other_grant["token"]]):
                    raise AssertionError("another tenant's valid room ticket entered the owner's call")
            except InvalidStatus as e:
                check(e.response.status_code == 401, "wrong status for foreign room ticket")
            with connect(ws_url, proxy=None, origin=front,
                         subprotocols=["lamp.v1", "lamp.ticket." + grant["token"]],
                         open_timeout=5, close_timeout=3) as ws:
                check(ws.subprotocol == "lamp.v1", "server failed to negotiate call protocol")
                start = 0 if sync else 2
                counts = [speak(ws, text, check_speech_prewarm if text == SPOKEN[0] else None)
                          for text in SPOKEN[start:start+2]]
                check(http_delete(origin, owner) == 204, "owner could not end the active call")
            if sync:
                shared_id = room
                def committed():
                    rows = [r for r in call(history, token=owner) if r.get("call", {}).get("call_id") == room]
                    return rows if len(rows) >= 4 else None
                turns = until(committed, "two shared user/assistant voice turns")
                check([r["role"] for r in turns] == ["user", "assistant", "user", "assistant"], str(turns))
                check(all(r["modality"] == "AUDIO_CALL" and len(r.get("media", [])) == 1 and
                          r["media"][0]["mime"] == "audio/wav" and r["media"][0]["uri"].startswith("artifact://")
                          for r in turns), "missing durable audio artifacts")
                check(all(r["call"].get("ttfa_ms", 0) > 0 for r in turns if r["role"] == "assistant"),
                      "missing first-audio timing on committed assistant turn")
                for row in turns:
                    check_archive(front, owner, other, row)
            else:
                turns = [r for r in call(history, token=owner) if r.get("call", {}).get("call_id") == room]
                check(not turns, "private call reached primary history")
            evidence.append({"sync": sync, "pcm_bytes_per_reply": counts, "primary_voice_events": len(turns),
                             "verified_wav_files": len(turns),
                             "saved_ttfa_ms": [r["call"]["ttfa_ms"] for r in turns if r["role"] == "assistant"]})

        text_turn(front, owner, "after private call")
        check(http_delete(front + "/v1/realtime/calls/" + other_grant["call_id"], other) == 204,
              "second tenant could not release its own room")
        check(model.asr == list(SPOKEN) and model.tts == ["Reply to " + t + "." for t in SPOKEN], "unexpected ASR/TTS count")
        check(len(model.chats) == 6, "duplicated or missing VLM request")
        public, private, follow = (json.dumps(model.chats[i]) for i in (1, 3, 5))
        check("before shared call" in public, "sync call lacked primary text history")
        check("before shared call" not in private and not any(t in private for t in SPOKEN[:2]), "private call seeded with primary history")
        check(all(t in follow for t in SPOKEN[:2]) and not any(t in follow for t in SPOKEN[2:]), "follow-up text context leaked or lost turns")
        rows = call(history, token=owner)
        check(len(rows) == 8 and sum(r.get("call", {}).get("call_id") == shared_id for r in rows) == 4, str(rows))
        print(json.dumps({"signed_processes": ["gateway", "realtime", "runtime"], "calls": evidence,
                          "speech_prewarm_before_asr": True,
                          "asr_requests": len(model.asr), "vlm_requests": len(model.chats),
                          "tts_requests": len(model.tts), "final_history_events": len(rows),
                          "cross_tenant_get_delete": [404, 404]}), flush=True)


def main():
    with tempfile.TemporaryDirectory(prefix="lamp-phase5-calls-") as tmp, database() as dsn:
        work = Path(tmp)
        subprocess.run(["go", "build", "-o", str(work) + "/", "./cmd/lamp-runtime", "./cmd/lamp-gateway",
                        "./cmd/lamp-realtime"], cwd=ROOT, check=True)
        subprocess.run(["go", "run", "./deploy/identity", "-out", str(work / "keys")], cwd=ROOT, check=True)
        scenario(work, dsn)


if __name__ == "__main__":
    main()
