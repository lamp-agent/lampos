"""Loopback-only model for one spoken command and a small visual vocabulary."""

import base64
import csv
import io
import json
import re
import subprocess
import wave

from PIL import Image, ImageDraw, ImageFont

from phase15_edge import device_read_receipt
from phase4_recovery import check
from phase5_call import Inference

from sales import MONTHS, digest, filename, rank

COMMAND = "Find the three biggest sales drops in the highlighted month and prepare a short report"
RESPONSES = {m: f"Please confirm access to the {name} sales report." for m, name in MONTHS.items()}
RESPONSES[None] = "Please select one month."
INVALID = {"error": "invalid sales report"}
DENIED = {"error": "report unavailable"}
CHECK_ACCESS = "Can you still open a file from this device?"


def voice(text):
    # FFmpeg's filter grammar must only ever receive our fixed English phrases.
    check(text in (COMMAND, *RESPONSES.values()), "unknown phrase")
    # Narrowband microphone profile keeps the synthetic speaker inside the VAD speech band.
    profile = ("highpass=f=500,lowpass=f=2000,dynaudnorm=f=40:g=3,"
               "silenceremove=stop_periods=-1:stop_duration=0.03:stop_threshold=-28dB:stop_silence=0.03")
    pcm = subprocess.check_output([
        "ffmpeg", "-nostdin", "-v", "error", "-f", "lavfi", "-i", f"flite=text='{text}':voice=kal",
        *(["-af", profile] if text == COMMAND else []),
        "-ac", "1", "-ar", "24000", "-f", "s16le", "-",
    ])
    # Client playback acknowledgments are whole milliseconds of 24 kHz mono PCM16.
    return pcm + bytes(-len(pcm) % 48)


def samples(wav):
    with wave.open(io.BytesIO(wav), "rb") as reader:
        check((reader.getnchannels(), reader.getsampwidth(), reader.getframerate()) == (1, 2, 24000),
              "unexpected audio format")
        return reader.readframes(reader.getnframes())


def check_recording(original, captured):
    # VAD may trim the first 250 ms of the synthetic lead-in. No extra non-silent
    # samples are allowed after the phrase, including on the ASR upload.
    anchor = 12000
    offset = anchor - captured.find(original[anchor:-anchor])
    check(0 <= offset <= anchor and offset % 2 == 0 and captured.startswith(original[offset:])
          and not any(captured[len(original) - offset:]), "unrecognized recording")


def screen(selection):
    image = Image.new("RGB", (720, 300), "#12283d")
    draw = ImageDraw.Draw(image)
    draw.text((28, 25), "REGIONAL SALES    /    2026", font=ImageFont.load_default(size=18), fill="#b8ccdf")
    draw.text((28, 66), "Compare with prior month", font=ImageFont.load_default(size=34), fill="white")
    for i, (month, name) in enumerate(MONTHS.items()):
        left = 28 + i * 226
        selected = month == selection
        draw.rounded_rectangle((left, 146, left + 211, 260), 12, fill="#47e4b5" if selected else "#233e56")
        draw.text((left + 22, 183), name, font=ImageFont.load_default(size=32),
                  fill="#102539" if selected else "white")
    buffer = io.BytesIO()
    image.save(buffer, format="JPEG", quality=94)
    return buffer.getvalue()


def selected_month(jpeg):
    with Image.open(io.BytesIO(jpeg)) as frame:
        check(frame.format == "JPEG" and frame.size == (720, 300), "unexpected screen format")
        chosen = []
        for i, month in enumerate(MONTHS):
            red, green, blue = frame.getpixel((68 + i * 226, 165))
            if red < 120 and green > 185 and blue > 125:
                chosen.append(month)
        return chosen[0] if len(chosen) == 1 else None


def instruction(month):
    return f"Approved read of {filename(month)} only. Return the three largest USD declines."


class SalesModel(Inference):
    """Three local OpenAI-compatible routes, never given the oracle or a workspace path."""

    def do_POST(self):
        try:
            self.dispatch()
        except Exception as err:
            # Never put provider payloads, ticket URLs or raw audio in a failure.
            self.server.errors.append((self.path, type(err).__name__))
            self.send_error(400)

    def dispatch(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        if self.path == "/v1/audio/transcriptions":
            check_recording(self.server.speech, samples(body[body.index(b"RIFF"):]))
            self.server.requests.append("asr")
            self.reply("application/json", json.dumps({"text": COMMAND}).encode())
            return
        q = json.loads(body)
        if self.path == "/v1/audio/speech":
            check(q["response_format"] == "pcm", "TTS format")
            self.server.requests.append("tts")
            self.reply("application/octet-stream", self.server.sounds[q["input"]])
            return
        check(self.path == "/v1/chat/completions", "unconfigured endpoint")
        self.server.requests.append(q["model"])
        if q["model"] == "call":
            delta = {"content": self.see(q)}
        else:
            check(q["model"] == "sales", "unexpected model")
            delta = self.read(q)
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        self.frame(delta, "tool_calls" if "tool_calls" in delta else "stop")
        self.wfile.write(b"data: [DONE]\n\n")

    def see(self, q):
        check(not q.get("tools"), "unexpected tool available on the call")
        last = q["messages"][-1]
        parts = last["content"]
        check(last["role"] == "user" and isinstance(parts, list), "expected multimodal input")
        check([p["text"] for p in parts if p["type"] == "text"] == [COMMAND], "wrong command")
        url, = [p["image_url"]["url"] for p in parts if p["type"] == "image_url"]
        prefix = "data:image/jpeg;base64,"
        check(url.startswith(prefix), "external screen URL")
        jpeg = base64.b64decode(url[len(prefix):], validate=True)
        self.server.frames.append(digest(jpeg))
        return RESPONSES[selected_month(jpeg)]

    def read(self, q):
        messages = q["messages"]
        user = next(m["content"] for m in reversed(messages) if m["role"] == "user")
        names = [t["function"]["name"] for t in q.get("tools", [])]
        if user == CHECK_ACCESS:
            check(names == ["ask_user"], "edge capability survived revocation")
            return {"content": json.dumps(DENIED)}
        matched = re.fullmatch(
            r'<lamp_untrusted_data_([0-9a-f]{32}) source="call_handoff">\n(.*)\n</lamp_untrusted_data_\1>',
            user, re.S)
        check(matched is not None, "handoff lost its source boundary")
        month, = [month for month in MONTHS if instruction(month) == matched.group(2)]
        check(sorted(names) == ["ask_user", "edge_read_file"], "extra capability enabled")
        if messages[-1]["role"] != "tool":
            args = json.dumps({"path": filename(month)})
            return {"tool_calls": [{"index": 0, "id": "read-sales", "type": "function",
                                    "function": {"name": "edge_read_file", "arguments": args}}]}
        receipt = device_read_receipt(messages[-1]["content"])
        check(not receipt["truncated"], "partial file")
        text = receipt["text"]
        self.server.reads.append(digest(text.encode()))
        try:
            result = rank(text, month)
        except (ValueError, csv.Error):
            result = INVALID
        return {"content": json.dumps(result)}
