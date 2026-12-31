"""HTTP observations and a deterministic model for the two-binary LampOS rollout."""

from dataclasses import dataclass, field
import json
import re
import threading
import time
from urllib.error import HTTPError
import uuid

from phase4_recovery import Model, call, check, request, status, until


def answer(marker):
    return "Recorded " + marker + "."


def reason(exc):
    # Only fixed check names and exception types belong in a public report.
    if isinstance(exc, HTTPError):
        return f"http_{exc.code}"
    if isinstance(exc, AssertionError) and re.fullmatch("[a-z][a-z0-9_]{1,63}", str(exc)):
        return str(exc)
    return type(exc).__name__


@dataclass
class Step:
    node: str
    marker: str
    action: str
    prior: tuple
    entered: threading.Event = field(default_factory=threading.Event)
    release: threading.Event = field(default_factory=threading.Event)
    receipt: str = ""
    observed: float = 0


class Script:
    """Each process has its own loopback endpoint and the same configured model."""

    def __init__(self):
        self.guard = threading.Lock()
        self.steps = []
        self.calls = 0
        self.failed = ""

    def expect(self, node, marker, action="answer", *, pause=False, prior=()):
        step = Step(node, marker, action, prior)
        if not pause:
            step.release.set()
        with self.guard:
            self.steps.append(step)
        return step

    def accept(self, node, data):
        with self.guard:
            self.calls += 1
            check(self.calls <= len(self.steps), "unexpected_model_request")
            step = self.steps[self.calls - 1]
        messages = data["messages"]
        users = [m["content"] for m in messages if m["role"] == "user"]
        check(node == step.node and data["model"] == "rollout-local", "wrong_worker")
        check(users and step.marker in json.dumps(users[-1]), "wrong_prompt")
        history = json.dumps([m.get("content") for m in messages if m["role"] == "assistant"])
        check(all(history.count(answer(m)) == 1 for m in step.prior), "lost_or_repeated_model_context")
        outputs = [m["content"] for m in messages
                   if m["role"] == "tool" and m["tool_call_id"] == step.marker]
        if step.action in ("resume", "abandon"):
            check(len(outputs) == 1, "missing_or_repeated_tool_result")
            step.receipt = outputs[0]
            observed = json.loads(step.receipt)
            check(observed["zone"] == "UTC" and observed["time"], "invalid_clock_receipt")
        else:
            check(not outputs, "clock_already_dispatched")
        if step.action == "clock":
            check(any(t["function"]["name"] == "current_time" for t in data["tools"]), "clock_not_granted")
        return step

    def await_step(self, step):
        until(lambda: self.failed or step.entered.is_set(), "model step", 20)
        check(not self.failed, self.failed)

    def verify(self):
        with self.guard:
            check(not self.failed, self.failed)
            check(self.calls == len(self.steps), "model_call_count_mismatch")

    def unblock(self):
        for step in self.steps:
            step.release.set()


class LocalChat(Model):
    def do_POST(self):
        script = self.server.script
        try:
            n = int(self.headers["Content-Length"])
            check(0 < n <= 2 << 20 and self.path == "/v1/chat/completions", "unexpected_model_endpoint")
            step = script.accept(self.server.node, json.loads(self.rfile.read(n)))
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            step.observed = time.monotonic()
            step.entered.set()
            check(step.release.wait(50), "model_gate_timeout")
            if step.action == "abandon":
                return
            if step.action == "clock":
                self.frame({"tool_calls": [{"index": 0, "type": "function", "id": step.marker,
                             "function": {"name": "current_time", "arguments": "{}"}}]}, "tool_calls")
            else:
                self.frame({"content": answer(step.marker)}, "stop")
            self.wfile.write(b"data: [DONE]\n\n")
        except Exception as exc:
            # Never echo the request body, model context or service credentials.
            script.failed = reason(exc)
            self.close_connection = True


@dataclass(frozen=True)
class Turn:
    run: str
    marker: str
    queued: bool


def check_view(events, turns):
    ids = {t.run for t in turns}
    check(all(e.get("run_id") in ids for e in events if e["type"] == "ui.text.delta"), "orphaned_answer")
    check([e["run_id"] for e in events if e["type"] == "ui.run.completed"] == [t.run for t in turns],
          "missing_or_repeated_completion")
    completed = [e["run_id"] for e in events if e["type"] == "ui.run.status"
                 and e["data"]["status"] == "COMPLETED"]
    check(completed == [t.run for t in turns], "missing_or_repeated_final_status")
    queue = [(e["run_id"], e["data"]["item_id"], e["data"]["status"])
             for e in events if e["type"] == "ui.queue.updated"]
    check(queue == [(t.run, t.run, state) for t in turns if t.queued for state in ("PENDING", "DISPATCHED")],
          "incorrect_queue_transitions")
    for turn in turns:
        text = "".join(e["data"]["text"] for e in events if e["type"] == "ui.text.delta"
                       and e.get("run_id") == turn.run)
        check(text == answer(turn.marker), "incorrect_rendered_text")


def check_history(events, sid, turns):
    check(len({e["id"] for e in events}) == len(events) and
          all(e["session_id"] == sid and e["seq_no"] == n for n, e in enumerate(events, 1)),
          "history_identity_or_sequence")
    index = 0
    for turn in turns:
        clock = turn.marker.startswith("clock-")
        roles = ["user", "assistant", "tool", "assistant"] if clock else ["user", "assistant"]
        batch = events[index:index + len(roles)]
        check([e["role"] for e in batch] == roles and batch[0]["text"] == turn.marker
              and batch[-1]["text"] == answer(turn.marker), "incorrect_canonical_turn")
        if clock:
            calls = batch[1]["tool"]["ToolCalls"]
            check(len(calls) == 1 and calls[0]["Name"] == "current_time" and
                  calls[0]["ID"] == batch[2]["tool"]["ToolCallID"] == turn.marker,
                  "tool_identity_mismatch")
        index += len(roles)
    check(index == len(events), "extra_canonical_event")


class Room:
    """Keep the last observed history and both BFF journals across the switch."""

    def __init__(self, sid, owner, other):
        self.sid = str(uuid.UUID(sid))
        self.owner, self.other = owner, other
        self.path = "/sessions/" + self.sid
        self.turns, self.history, self.view, self.im = [], [], [], []
        self.revision = None
        self.replays = self.denied = 0

    def submit(self, origin, marker, *, queued=False):
        path = self.path + ("/queue" if queued else "/messages")
        result = call(origin + "/bff/v1" + path, token=self.owner, data={"text": marker},
                      headers={"Idempotency-Key": marker})
        rid = str(uuid.UUID(result["run_id"]))
        check(result["session_id"] == self.sid and (not queued or result["queue_id"] == rid),
              "wrong_admission")
        return Turn(rid, marker, queued)

    def replay(self, origin, *turns):
        for t in turns:
            check(self.submit(origin, t.marker, queued=t.queued) == t, "duplicate_admission")
            self.replays += 1

    def run(self, origin, turn):
        state = call(origin + "/v1/agent-api/runs/" + turn.run, token=self.owner)
        check(state["id"] == turn.run and state["session_id"] == self.sid, "wrong_run")
        return state

    def pending(self, origin, queued):
        items = call(origin + "/bff/v1" + self.path + "/queue", token=self.owner)
        check(len(items) == 1 and items[0]["id"] == queued.run and items[0]["text"] == queued.marker
              and items[0]["status"] == "PENDING", "wrong_pending_queue")
        row = self.run(origin, queued)
        check(row["status"] == "QUEUED" and row["lease_epoch"] == 0, "queued_turn_ran_early")

    def completed(self, origin, *turns):
        for turn in turns:
            def done():
                state = self.run(origin, turn)
                check(state["status"] in ("QUEUED", "RUNNING", "COMPLETED"), "turn_failed")
                return state["status"] == "COMPLETED"
            until(done, "run completion", 20)
        self.turns.extend(turns)
        # The committed status follows the answer's ui.run.completed frame.
        self.stream_until(origin, turns[-1].run, "ui.run.status", state="COMPLETED")

    def stream_until(self, origin, run_id, kind, *, state=None):
        # Resume the BFF cursor independently of canonical and neutral cursors.
        start = time.monotonic()
        cursor = len(self.view)
        url = origin + "/bff/v1" + self.path + "/stream?after_seq=0"
        seq, event = None, None
        with request(url, token=self.owner, headers={"Last-Event-ID": str(cursor)}, timeout=15) as stream:
            check(stream.headers.get_content_type() == "text/event-stream", "missing_bff_stream")
            for line in stream:
                check(time.monotonic() - start < 20, "bff_stream_timeout")
                if line.startswith(b"id:"):
                    seq = int(line[3:])
                elif line.startswith(b"event:"):
                    event = line[6:].strip().decode()
                elif line.startswith(b"data:"):
                    row = json.loads(line[5:])
                    cursor += 1
                    check(seq == row["seq_no"] == cursor and row["session_id"] == self.sid
                          and event == row["type"], "bff_resume_gap")
                    self.view.append(row)
                    seq, event = None, None
                    if row.get("run_id") == run_id and row["type"] == kind and (
                            state is None or row["data"]["status"] == state):
                        return row
        raise AssertionError("bff_stream_ended_early")

    def check_prefix(self, origin):
        page = call(origin + "/bff/v1" + self.path + "/view?limit=500", token=self.owner)
        check(not page["more"] and page["cursor"] == len(page["events"])
              and page["events"][:len(self.view)] == self.view, "bff_view_changed")
        return page

    def timeline(self, bff, count):
        # A nonempty cached IM page can precede a fresh tail. Only a request
        # at that page's own cursor is guaranteed to trigger catch-up.
        messages = []
        while len(messages) < count:
            url = bff + "/im?after_seq=" + str(len(messages))
            if self.revision is not None:
                url += "&lineage_revision=" + str(self.revision)
            page = call(url, token=self.owner)
            if self.revision is None:
                self.revision = int(page["lineage_revision"])
            check(page["session_id"] == self.sid and page["lineage_revision"] == self.revision
                  and page["messages"], "im_page_changed")
            messages.extend(page["messages"])
            check(page["cursor"] == len(messages) <= count and page["more"] == (len(messages) < count),
                  "im_cursor_changed")
        return messages

    def verify(self, origin):
        api = origin + "/v1/agent-api" + self.path
        bff = origin + "/bff/v1" + self.path
        events = call(api + "/events", token=self.owner)
        check_history(events, self.sid, self.turns)
        check(events[:len(self.history)] == self.history, "canonical_prefix_changed")
        info = call(bff, token=self.owner)
        check(info["last_seq_no"] == info["active_head_seq_no"] == len(events), "session_head_changed")
        projected = call(bff + "/events", token=self.owner)
        check([e["id"] for e in projected] == [e["id"] for e in events], "bff_history_mismatch")
        runs = call(bff + "/runs", token=self.owner)
        check(len(runs) == len(self.turns) and {r["id"] for r in runs} == {t.run for t in self.turns}
              and all(r["status"] == "COMPLETED" for r in runs), "run_count_or_status_changed")
        check(not call(bff + "/queue", token=self.owner), "queue_not_empty")
        view = self.check_prefix(origin)
        snap = call(bff + "/snapshot?limit=500", token=self.owner)
        rows = view["events"]
        check(rows == self.view, "missing_bff_frame")
        check(not snap["more"] and snap["cursor"] == view["cursor"], "bff_snapshot_cursor_changed")
        check_view(rows, self.turns)
        check_view(snap["events"], self.turns)
        messages = self.timeline(bff, len(events))
        check(messages[:len(self.im)] == self.im
              and len({m["message_id"] for m in messages}) == len(events)
              and all(m["id"] == e["id"] and m["seq_no"] == m["im_seq"] == e["seq_no"]
                      and (m["display"] == "activity" if e["modality"] == "TOOL"
                           else m["display"] == "text" and m["text"] == e["text"])
                      for m, e in zip(messages, events)), "im_timeline_changed")
        self.history, self.view, self.im = events, rows, messages
        for url in (api + "/events", bff + "/snapshot", bff + "/im", origin + "/bff/v1/runs/" + self.turns[-1].run):
            check(status(url, token=self.other) in (403, 404), "foreign_owner_accepted")
            self.denied += 1
