"""Fast checks for the fail-closed boundaries of the local restore drill."""

import contextlib
import io
import json
import os
from pathlib import Path
import unittest
from unittest.mock import MagicMock, patch

import postgres_restore as drill


class RestoreTest(unittest.TestCase):
    def test_reject_remote_binding(self):
        with self.assertRaises(AssertionError):
            drill.Primary({"LAMP_TEST_PG_CONTAINER": "fixture",
                           "LAMP_TEST_POSTGRES_DSN": "postgres://external.invalid/lamp_test"})

    def test_inherited_settings_cannot_select_targets(self):
        inherited = {"LAMP_POSTGRES_DSN": "ignored", "LAMP_TEST_MINIO_IMAGE": "ignored",
                     "PGHOST": "ignored", "OTEL_EXPORTER_OTLP_ENDPOINT": "ignored"}

        def exercise(_, bindings):
            self.assertEqual(bindings, {"source": "local"})
            self.assertTrue(inherited.keys().isdisjoint(os.environ))
            self.assertEqual(os.environ["GOMAXPROCS"], "2")

        with patch.dict(os.environ, inherited), patch("sys.argv", ["restore"]), \
                patch.object(drill, "ensure_local"), patch.object(drill, "build"), \
                patch.object(drill, "services", return_value=contextlib.nullcontext({"source": "local"})), \
                patch.object(drill, "exercise", side_effect=exercise) as executed, \
                contextlib.redirect_stdout(io.StringIO()):
            drill.main()
            executed.assert_called_once()

    def test_skipped_or_failed_helper_never_authorizes_reopening(self):
        primary = MagicMock(dsn="fixture")
        primary.inspect.return_value = {"system_id": "local"}
        with patch.object(drill.subprocess, "run") as run:
            for code, output in ((0, "PASS"), (0, "--- SKIP: TestPostgresRestoreFence"),
                                 (1, "--- PASS: TestPostgresRestoreFence")):
                run.return_value.returncode = code
                run.return_value.stdout = output
                with self.assertRaises(AssertionError):
                    drill.fence(Path("."), primary, {})
            run.return_value.stdout = "invalid drill evidence"
            primary.sql.return_value = "1"
            with self.assertRaises(AssertionError):
                drill.fence(Path("."), primary, {}, reject=True)

    def test_failed_evidence_check_blocks_target_traffic(self):
        original = dict(job="source", completed=1, digest="example")
        for fail_after in ("source", "target"):
            with self.subTest(fail_after=fail_after), patch.object(drill, "emit"), \
                    patch.object(drill, "Primary") as source_cls, patch.object(drill, "Cell") as cell_cls, \
                    patch.object(drill, "services", return_value=contextlib.nullcontext({})), \
                    patch.object(drill, "restore") as restore, patch.object(drill, "free_ports", return_value=[0]), \
                    patch.object(drill, "fence") as fence:
                source, cell, target = source_cls.return_value, cell_cls.return_value, restore.return_value
                source.archive.return_value = b"PGDMP"
                source.wait_for_receipt.return_value = original
                target.wait_for_receipt.return_value = dict(original, job="replay")
                cell.serve.return_value.__enter__.return_value.calls = 6
                cell.erase.return_value = original["job"]

                def check_proof(_, __, proof, *, verify_only=False, reject=False):
                    if not reject and verify_only == (fail_after == "target"):
                        raise AssertionError("verification failed")

                fence.side_effect = check_proof
                with self.assertRaisesRegex(AssertionError, "verification failed"):
                    drill.exercise(Path("."), {})
                cell.serve.assert_called_once_with(source.dsn)
                self.assertEqual(cell.scheduler.call_count, int(fail_after == "target"))
                cell.verify.assert_not_called()

    def test_unredacted_or_incomplete_ledger_is_not_exported(self):
        primary = drill.Primary({"LAMP_TEST_PG_CONTAINER": "fixture",
                                 "LAMP_TEST_POSTGRES_DSN": "postgres://127.0.0.1/lamp_test"})
        row = dict(step=5, attempts=0, redacted=True, receipt="example", completed=1, digest="example", job="job")
        for key, value in (("redacted", False), ("completed", None), ("receipt", "")):
            with patch.object(primary, "sql", return_value=json.dumps({**row, key: value})), patch.object(drill, "emit"):
                with self.assertRaises(AssertionError):
                    primary.wait_for_receipt("test")

    def test_bad_head_or_missing_rows_stop_restore(self):
        primary = drill.Primary({"LAMP_TEST_PG_CONTAINER": "fixture",
                                 "LAMP_TEST_POSTGRES_DSN": "postgres://127.0.0.1/lamp_test"})
        data = dict(sessions=6, views=12, events=12, runs=6, view_events=60, consistent=True,
                    unfinished=0, triggers=0, outbox=0)
        for key, value in (("consistent", False), ("views", 5), ("events", 11), ("runs", 5), ("view_events", 0),
                           ("unfinished", 1), ("triggers", 1), ("outbox", 1)):
            with patch.object(primary, "sql", return_value=json.dumps({**data, key: value})), patch.object(drill, "emit"):
                with self.assertRaises(AssertionError):
                    primary.snapshot(6, 12)


if __name__ == "__main__":
    unittest.main()
