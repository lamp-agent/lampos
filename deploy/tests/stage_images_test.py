"""Test registry staging without any remote credentials, published tags or network calls."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import call, patch

from release_oci_test import image, oci
import stage_images as stage


class StageTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.archives = self.root / "release-oci"
        self.receipts = self.root / "release-images"
        self.version, self.commit = "1.6.0", "a" * 40
        self.digests = {}
        for name in sorted(oci.IMAGES):
            layout = self.root / name
            digest = self.digests[name] = image(layout, name, self.version, self.commit)
            stage.prepare(layout, self.archives, name, digest, self.version, self.commit)
        self.archive = self.archives / "lampos.oci.tar"
        self.digest = self.digests["lampos"]
        self.sleep = self.enterContext(patch.object(stage.time, "sleep"))

    def stage_all(self):
        stage.stage(self.archives, self.receipts, self.version, self.commit)

    def test_only_the_same_bytes_are_retried_on_registry_blob_errors(self):
        target = f"ghcr.io/lamp-agent/lampos@{self.digest}"
        raw = (self.root / "lampos" / oci.blob(self.digest)).read_bytes()
        replies = [
            subprocess.CompletedProcess([], 1, stderr=(
                f'Error from destination registry for "{target}": blob unknown: blob unknown to registry\n'.encode())),
            subprocess.CompletedProcess([], 1, stderr=b'Error response from registry: manifest blob unknown: missing'),
            subprocess.CompletedProcess([], 0), subprocess.CompletedProcess([], 0, stdout=raw)]
        with patch.object(stage.subprocess, "run", side_effect=replies) as run:
            stage.upload(self.archive, "lampos", self.digest)
        self.assertEqual(self.sleep.call_args_list, [call(5), call(15)])
        cp = ["oras", "cp", "--force", "--concurrency", "3", "--from-oci-layout",
              f"{self.archive}@{self.digest}", target]
        self.assertEqual([c.args[0] for c in run.call_args_list],
                         [cp] * 3 + [["oras", "manifest", "fetch", "--output", "-", target]])

    def test_retry_limit_and_non_retryable_failures(self):
        for diagnostic, attempts in (
                (b'Error response from registry: BLOB_UNKNOWN: blob unknown to registry', 3),
                (b'Error response from registry: denied: blob unknown to registry', 1),
                (b'Error response from registry: manifest invalid: rejected', 1),
                (b'Error response from registry: unauthorized: authentication required', 1),
                (b'local source: blob unknown to registry', 1)):
            with self.subTest(diagnostic=diagnostic), patch.object(
                    stage.subprocess, "run", return_value=subprocess.CompletedProcess([], 1, stderr=diagnostic)) as run:
                self.sleep.reset_mock()
                with self.assertRaises(RuntimeError):
                    self.stage_all()
                self.assertEqual(run.call_count, attempts)
                self.assertEqual(self.sleep.call_count, attempts - 1)
                self.assertFalse(self.receipts.exists())

    def test_archive_change_during_backoff_aborts_before_second_upload(self):
        self.sleep.side_effect = lambda _: self.archive.write_bytes(b"replacement")
        failure = subprocess.CompletedProcess([], 1, stderr=b'Error response from registry: blob unknown: missing')
        with patch.object(stage.subprocess, "run", return_value=failure) as run:
            with self.assertRaisesRegex(ValueError, "changed"):
                self.stage_all()
        self.assertEqual(run.call_count, 1)
        self.assertFalse(self.receipts.exists())

    def test_unverified_remote_bytes_cannot_create_any_receipt(self):
        def registry(args, **kwargs):
            if args[1] == "cp":
                return subprocess.CompletedProcess(args, 0)
            name, digest = args[-1].split("/")[-1].split("@")
            raw = (self.root / name / oci.blob(digest)).read_bytes()
            if name == "lampos-web":
                raw += b" "
            return subprocess.CompletedProcess(args, 0, stdout=raw)

        with patch.object(stage.subprocess, "run", side_effect=registry) as run:
            with self.assertRaisesRegex(ValueError, "Remote OCI index"):
                self.stage_all()
        self.assertEqual(run.call_count, 2 * len(oci.IMAGES))
        self.sleep.assert_not_called()
        self.assertFalse(self.receipts.exists())

    def test_wrong_commit_or_incomplete_set_blocks_the_first_upload(self):
        with patch.object(stage.subprocess, "run") as run:
            with self.assertRaisesRegex(ValueError, "labels"):
                stage.stage(self.archives, self.receipts, self.version, "b" * 40)
            self.archive.unlink()
            with self.assertRaisesRegex(ValueError, "complete set"):
                self.stage_all()
            run.assert_not_called()

    def test_manual_dispatch_cannot_write_even_with_a_tag_ref(self):
        env = {"GITHUB_EVENT_NAME": "workflow_dispatch", "GITHUB_REPOSITORY": oci.REPO,
               "GITHUB_REF": "refs/tags/v" + self.version}
        argv = ["stage_images.py", "--commit", self.commit, "--version", self.version, "stage"]
        with patch.dict(os.environ, env), patch.object(sys, "argv", argv), patch.object(stage, "stage") as upload:
            with self.assertRaises(SystemExit):
                stage.main()
            upload.assert_not_called()

    @unittest.skipUnless(shutil.which("oras"), "ORAS is installed in delivery CI")
    def test_oras_copies_only_digests_and_verifies_all_five_indexes(self):
        # Substitute a fresh local OCI store for each registry repository.
        # Preserve the same digest-only target and use the real ORAS CLI.
        original = subprocess.run
        registry = self.root / "registry"

        def local(args, **options):
            name = args[-1].split("/")[-1].split("@")[0]
            self.assertEqual(args[-1], f"ghcr.io/lamp-agent/{name}@{self.digests[name]}")
            flag = "--to-oci-layout" if args[1] == "cp" else "--oci-layout"
            return original([*args[:-1], flag, f"{registry / name}@{self.digests[name]}"], **options)

        with patch.object(stage.subprocess, "run", side_effect=local):
            self.stage_all()
        self.assertEqual({p.name: p.read_text().strip() for p in self.receipts.iterdir()}, self.digests)
        for name in self.digests:
            tags = subprocess.check_output(["oras", "repo", "tags", "--format", "json", "--oci-layout", registry / name])
            self.assertEqual(json.loads(tags)["tags"], [])
            for blob in (self.root / name / oci.BLOBS).iterdir():
                self.assertEqual(blob.read_bytes(), (registry / name / oci.BLOBS / blob.name).read_bytes())


if __name__ == "__main__":
    unittest.main()
