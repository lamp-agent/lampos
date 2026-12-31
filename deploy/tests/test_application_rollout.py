"""Offline gate tests. Run application_rollout.py separately for release evidence."""

import contextlib
import copy
from email.message import Message
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import application_rollout as drill
from application_rollout_probe import Room, Script, Turn, answer, check_history, check_view, reason
import golden_services


class Inputs(unittest.TestCase):
    def test_copies_and_checks_both_digests_before_execution(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            a, b = root / "a", root / "b"
            for path in (a, b):
                path.write_bytes(path.name.encode())
                path.chmod(0o500)
            opts = drill.arguments(["--previous", str(a), "--candidate", str(b)])
            opts.previous_sha256 = hashlib.sha256(b"a").hexdigest()
            opts.candidate_sha256 = "0" * 64

            def copy(label):
                directory = root / label
                directory.mkdir()
                return drill.binaries(directory, {}, opts)

            with patch.object(drill.subprocess, "run") as run, patch.object(drill, "emit"):
                with self.assertRaisesRegex(AssertionError, "binary_digest_mismatch"):
                    copy("wrong-pin")
                opts.candidate_sha256 = opts.previous_sha256
                opts.candidate = a
                with self.assertRaisesRegex(AssertionError, "identical_binaries"):
                    copy("same")
                run.assert_not_called()
                opts.candidate, opts.candidate_sha256 = b, hashlib.sha256(b"b").hexdigest()
                old = subprocess.CompletedProcess([], 0, b"LampOS v1.10.0\n")
                new = subprocess.CompletedProcess([], 0, b"LampOS v1.11.0\n")
                run.side_effect = [old, old]
                with self.assertRaisesRegex(AssertionError, "binary_version_mismatch"):
                    copy("different-files-same-version")
                run.side_effect = [old, new]
                originals = {drill.PREVIOUS: a, drill.CANDIDATE: b}
                for version, path in copy("match").items():
                    self.assertNotEqual(path, originals[version])
                    self.assertEqual(path.read_bytes(), originals[version].read_bytes())

    def test_historical_schema_is_explicit_and_complete(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(golden_services, "ROOT", Path(tmp)):
            directory = Path(tmp) / "deploy/postgres/migrations"
            directory.mkdir(parents=True)
            files = [directory / f"{n:04d}_x.up.sql" for n in range(1, 4)]
            for path in files:
                path.touch()
            self.assertEqual(golden_services.migration_files(), files)
            self.assertEqual(golden_services.migration_files(2), files[:2])
            files[0].unlink()
            with self.assertRaises(ValueError):
                golden_services.migration_files(2)
        for settings in (dict(objects=True), dict(objects=False, soak_slots=1)):
            with self.assertRaises(ValueError), golden_services.services(small_storage=True, **settings):
                self.fail("a compact replay must not impose storage limits on other workloads")

    def test_inherited_services_and_secrets_cannot_choose_targets(self):
        inherited = {"LAMP_TEST_POSTGRES_DSN": "unused", "LAMP_VALKEY_URL": "unused",
                     "PGHOST": "unused", "OTEL_EXPORTER_OTLP_ENDPOINT": "unused", "OPENAI_API_KEY": "unused"}
        out = io.StringIO()

        def exercise(*, objects, through_schema, small_storage):
            self.assertFalse(objects)
            self.assertTrue(small_storage)
            self.assertEqual(through_schema, 45)
            self.assertNotIn("LAMP_TEST_POSTGRES_DSN", os.environ)
            return contextlib.nullcontext({"isolated": True})

        with patch.dict(os.environ, inherited), patch.object(drill, "ensure_local"), \
                patch("sys.argv", ["rollout", "--previous", "old", "--candidate", "new"]), \
                patch.object(drill, "docker"), patch.object(drill, "binaries", return_value={drill.PREVIOUS: "old"}), \
                patch.object(drill, "credentials", return_value={}), patch.object(drill, "services", side_effect=exercise), \
                patch.object(drill, "Drill") as case, contextlib.redirect_stdout(out):
            case.return_value.run.side_effect = RuntimeError("private token and database details")
            self.assertEqual(drill.main(), 1)
            _, _, _, env, bindings = case.call_args.args
            self.assertEqual(bindings, {"isolated": True})
            self.assertTrue(inherited.keys().isdisjoint(env))
        self.assertFalse(json.loads(out.getvalue())["passed"])
        self.assertNotIn("private token", out.getvalue())
        self.assertEqual(reason(AssertionError("private user text")), "AssertionError")


class Boundaries(unittest.TestCase):
    def test_bff_resume_checks_wire_cursor_type_and_owner(self):
        sid = "00000000-0000-0000-0000-000000000001"
        notice = dict(seq_no=1, session_id=sid, run_id="queued", type="ui.queue.updated")
        final = dict(seq_no=2, session_id=sid, run_id="queued", type="ui.run.completed")

        def sse(row, seq=None, name=None):
            data = f"id: {seq or row['seq_no']}\nevent: {name or row['type']}\ndata: {json.dumps(row)}\n\n"
            value = io.BytesIO(data.encode())
            value.headers = Message()
            value.headers["Content-Type"] = "text/event-stream"
            return value

        with patch("application_rollout_probe.request") as request:
            room = Room(sid, "owner", "other")
            request.side_effect = [sse(notice), sse(final)]
            self.assertEqual(room.stream_until("old", "queued", notice["type"]), notice)
            self.assertEqual(room.stream_until("new", "queued", final["type"]), final)
            self.assertEqual(room.view, [notice, final])
            self.assertEqual([args.kwargs["headers"]["Last-Event-ID"] for args in request.call_args_list],
                             ["0", "1"])
            request.side_effect = None
            for response in (sse(notice), sse(dict(final, seq_no=3)), sse(final, seq=1),
                             sse(final, name="other"), sse(dict(final, session_id="other"))):
                room.view = [notice]
                request.return_value = response
                with self.assertRaisesRegex(AssertionError, "bff_resume_gap"):
                    room.stream_until("new", "queued", final["type"])

    def test_clean_release_and_crash_have_different_boundaries(self):
        graceful = [("RUNNING", 1, 2), ("QUEUED", 1, 2), ("RUNNING", 2, 2)]
        crash = [("RUNNING", 1, 4), ("RUNNING", 2, 4)]
        drill.transition(graceful, 1, True)
        drill.transition(crash, 1, False)
        for rows, mode in ((graceful[::2], True), (graceful, False), (crash, True),
                           (crash[:-1] + [("RUNNING", 3, 4)], False)):
            with self.assertRaises(AssertionError):
                drill.transition(rows, 1, mode)

    def test_im_follows_the_cached_page_using_its_own_cursor_and_revision(self):
        room = Room("00000000-0000-0000-0000-000000000001", "owner", "other")
        room.view = [None] * 9
        first = dict(session_id=room.sid, lineage_revision=7, cursor=2, messages=[1, 2], more=True)
        last = dict(first, cursor=4, messages=[3, 4], more=False)
        with patch("application_rollout_probe.call") as call:
            call.side_effect = [first, last]
            self.assertEqual(room.timeline("bff", 4), [1, 2, 3, 4])
            self.assertEqual(call.call_args.args[0], "bff/im?after_seq=2&lineage_revision=7")
            for changed in (dict(last, lineage_revision=8), dict(last, messages=[]), dict(last, cursor=3),
                            dict(last, more=True), dict(last, session_id="other")):
                call.side_effect = [first, changed]
                with self.assertRaises(AssertionError):
                    room.timeline("bff", 4)

    def test_successor_must_hold_the_next_epoch_after_expiry(self):
        a = dict(status="RUNNING", lease_owner="a", lease_epoch=1, checkpoint_step=4,
                 lease_expires_at="2026-01-01T00:00:03Z")
        b = dict(status="RUNNING", lease_owner="b", lease_epoch=2, checkpoint_step=4,
                 updated_at="2026-01-01T00:00:03.001Z")
        drill.check_claim(a, b, False)
        for change in (dict(lease_owner="a"), dict(lease_epoch=1), dict(lease_epoch=3), dict(checkpoint_step=3),
                       dict(updated_at="2026-01-01T00:00:02Z")):
            with self.assertRaises(AssertionError):
                drill.check_claim(a, {**b, **change}, False)

    def test_tool_and_answer_must_survive_once(self):
        turn = Turn("run", "clock-upgrade", False)
        rows = [{"role": "user", "text": turn.marker},
                {"role": "assistant", "tool": {"ToolCalls": [{"ID": turn.marker, "Name": "current_time"}]}},
                {"role": "tool", "tool": {"ToolCallID": turn.marker}},
                {"role": "assistant", "text": answer(turn.marker)}]
        history = [dict(row, id=str(n), seq_no=n, session_id="room") for n, row in enumerate(rows, 1)]
        check_history(history, "room", [turn])
        wrong_tool = copy.deepcopy(history)
        wrong_tool[2]["tool"]["ToolCallID"] = "other"
        for wrong in (wrong_tool, history[:-1], history + history,
                      [dict(history[0], seq_no=2)] + history[1:], [dict(history[0], id="2")] + history[1:]):
            with self.assertRaises(AssertionError):
                check_history(wrong, "room", [turn])
        view = [dict(type="ui.text.delta", run_id=turn.run, data={"text": answer(turn.marker)}),
                dict(type="ui.run.completed", run_id=turn.run),
                dict(type="ui.run.status", run_id=turn.run, data={"status": "COMPLETED"})]
        check_view(view, [turn])
        for wrong in (view[1:], view[:-1], view + view, view + view[:1], view + [dict(view[0], run_id="other")]):
            with self.assertRaises(AssertionError):
                check_view(wrong, [turn])
        pending = Turn(turn.run, turn.marker, True)
        notices = [dict(type="ui.queue.updated", run_id=turn.run, data={"item_id": turn.run, "status": state})
                   for state in ("PENDING", "DISPATCHED")]
        check_view(notices + view, [pending])
        for rows in (view, notices[::-1] + view, notices + notices + view):
            with self.assertRaisesRegex(AssertionError, "incorrect_queue_transitions"):
                check_view(rows, [pending])

    def test_context_and_clock_receipt_must_reach_the_incoming_process(self):
        marker = "clock-rollback"
        receipt = json.dumps({"time": "2026-01-01T00:00:01Z", "zone": "UTC"})
        data = dict(model="rollout-local", messages=[dict(role="assistant", content=answer("prior")),
                    dict(role="user", content=marker), dict(role="assistant", tool_calls=[]),
                    dict(role="tool", tool_call_id=marker, content=receipt)])
        for node, inputs in (("rollback", data["messages"]), ("upgrade", data["messages"]),
                             ("rollback", data["messages"][1:]), ("rollback", data["messages"][:-1]),
                             ("rollback", data["messages"][:1] + data["messages"])):
            script = Script()
            script.expect("rollback", marker, "resume", prior=("prior",))
            if node == "rollback" and inputs == data["messages"]:
                self.assertEqual(script.accept(node, data).receipt, receipt)
            else:
                with self.assertRaises(AssertionError):
                    script.accept(node, dict(data, messages=inputs))


if __name__ == "__main__":
    unittest.main()
