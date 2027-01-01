"""Contract checks for the source release, Git tag and preview channel."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import yaml

DEPLOY = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(DEPLOY))
import release
import publish_release as publish
from release_oci_test import image
from release_checks_test import ReleaseChecksTest  # Also exercised by the ordinary delivery CI job.


class ReleaseTest(unittest.TestCase):
    def test_installation_guides_follow_the_rolling_window(self):
        schema = release.manifest(None)["postgres_schema"]
        guide = f"docs/UPGRADE_{schema:04d}.md"
        self.assertTrue((release.ROOT / guide).is_file())
        window = f"{schema - 1:04d}\u2013{schema:04d}"
        for name in ("README.md", "README.zh-CN.md"):
            with self.subTest(name=name):
                page = (release.ROOT / name).read_text(encoding="utf-8")
                self.assertIn(f"]({guide})", page)
                self.assertIn(window, page)

    def test_only_release_versions_can_be_tagged(self):
        self.assertEqual(release.channel("1.10.0", "v1.10.0"), "stable")
        for suffix in ("alpha.1", "beta.2", "rc.10"):
            version = "2.0.0-" + suffix
            self.assertEqual(release.channel(version, "v" + version), "preview")
        for value in ["1.2", "v1.2.0", "1.02.3", "1.2.3.4", "2.0.0-beta", "2.0.0-rc.0",
                      "2.0.0-dev.1", "2.0.0-rc.01", "2.0.0+foo", "1.2.3\nchannel=stable"]:
            with self.subTest(value=value), self.assertRaises(ValueError):
                release.channel(value, None)
        with self.assertRaises(ValueError):
            release.channel("2.0.0-rc.1", "v2.0.0")

    def test_package_lock_is_required(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(release, "ROOT", Path(directory)):
            (release.ROOT / "package.json").write_text('{"version":"1.2.3"}')
            (release.ROOT / "package-lock.json").write_text(
                '{"version":"1.2.3","packages":{"":{"version":"1.2.2"}}}')
            with self.assertRaisesRegex(ValueError, "lockfile"):
                release.package_version(".")

    def test_release_artifact_and_outputs(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "output"
            expected = release.manifest()
            sha = "1" * 40
            p = subprocess.run([sys.executable, str(DEPLOY / "release.py"), "metadata",
                                "--tag", "v" + expected["version"]], capture_output=True,
                               env=dict(os.environ, GITHUB_SHA=sha, GITHUB_OUTPUT=str(output)),
                               check=True, text=True)
            self.assertEqual(json.loads(p.stdout), dict(expected, commit=sha))
            self.assertEqual(output.read_text().splitlines(),
                             [f"{k}={expected[k]}" for k in ("version", "channel")] + [f"commit={sha}"])

    def test_only_the_serial_publisher_can_promote_images(self):
        workflow = yaml.safe_load(release.read(".github/workflows/release.yml"))
        jobs = workflow["jobs"]
        for name in ("containers", "binaries", "chart", "github-release"):
            self.assertIn("metadata", jobs[name]["needs"])
        self.assertEqual(workflow["permissions"], {"contents": "read"})
        matrix = jobs["containers"]["strategy"]["matrix"]["include"]
        self.assertEqual({row["image"] for row in matrix}, release.IMAGES)
        build, = [s["with"] for s in jobs["containers"]["steps"] if s.get("id") == "build"]
        self.assertEqual(build["platforms"], "linux/amd64,linux/arm64")
        self.assertFalse({"tags", "push"} & build.keys())
        self.assertEqual(jobs["containers"]["permissions"], {"contents": "read"})
        self.assertNotIn("docker/login-action", str(jobs["containers"]))
        self.assertTrue(build["outputs"].startswith("type=oci,tar=false,"))
        self.assertNotIn("push", build["outputs"])
        self.assertIn("name=", build["outputs"])
        self.assertIn("mode=", build["provenance"])
        self.assertIn("oci-mediatypes=true", build["outputs"])
        self.assertIn("org.opencontainers.image.revision=${{ needs.metadata.outputs.commit }}", build["labels"])
        self.assertIn("org.opencontainers.image.title=${{ matrix.image }}", build["labels"])
        job = jobs["github-release"]
        stage = jobs["stage-images"]
        self.assertEqual(set(job["needs"]), {"metadata", "containers", "stage-images", "binaries", "chart"})
        self.assertEqual(set(stage["needs"]), {"metadata", "containers", "release-checks"})
        self.assertEqual(stage["permissions"], {"actions": "read", "contents": "read", "packages": "write"})
        self.assertNotIn("publish_release.py", str(stage))
        self.assertIn("stage_images.py", str(stage))
        upload, = [s["with"] for s in jobs["containers"]["steps"] if s.get("uses", "").startswith("actions/upload-artifact@")]
        self.assertEqual(upload["name"], "lampos-oci-${{ matrix.image }}")
        self.assertEqual(upload["retention-days"], 7)
        self.assertEqual(upload["compression-level"], 0)
        self.assertTrue(upload.get("archive", True))
        for consumer, directory in ((stage, "release-oci"), (job, "release-dist")):
            self.assertIn("github.event_name == 'push'", consumer["if"])
            self.assertIn("refs/tags/v", consumer["if"])
            download, = [s["with"] for s in consumer["steps"] if s.get("with", {}).get("pattern") == "lampos-oci-*"]
            self.assertEqual(download["path"], directory)
            self.assertTrue(download["merge-multiple"])
            self.assertFalse(download.get("skip-decompress", False))
        self.assertIn("refs/tags/v", job["if"])
        self.assertFalse(job["concurrency"]["cancel-in-progress"])
        self.assertNotIn("github.ref", job["concurrency"]["group"])
        self.assertEqual(job["permissions"], {"actions": "read", "contents": "write", "packages": "write"})
        installer, = [s for s in job["steps"] if s.get("uses", "").startswith("oras-project/setup-oras@")]
        self.assertRegex(installer["uses"], r"@[0-9a-f]{40}$")
        self.assertRegex(installer["with"]["checksum"], r"^[0-9a-f]{64}$")
        delivery = yaml.safe_load(release.read(".github/workflows/ci.yml"))["jobs"]["delivery"]["steps"]
        self.assertIn(installer, delivery)
        self.assertIn(installer, stage["steps"])
        self.assertTrue(any("deploy/tests/stage_images_test.py" in s.get("run", "") for s in delivery))
        self.assertTrue(any("deploy/tests/release_oci_test.py" in s.get("run", "") for s in delivery))
        login, = [s for s in job["steps"] if s.get("uses", "").startswith("docker/login-action@")]
        assemble, = [s for s in job["steps"] if "release.py assemble" in s.get("run", "")]
        self.assertNotIn("--export-images", assemble["run"])
        self.assertLess(job["steps"].index(login), job["steps"].index(assemble))
        steps = "\n".join(step.get("run", "") for step in job["steps"])
        self.assertLess(steps.index("release.py assemble"), steps.index("sha256sum --check"))
        self.assertLess(steps.index("sha256sum --check"), steps.index("publish_release.py"))


class PublicationTest(unittest.TestCase):
    """Exercise the full publisher against local Git, GHCR and Releases command responses."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.sha = self.remote = "a" * 40
        self.versions = {}
        self.tags = {name: {} for name in release.IMAGES}
        self.rows, self.writes = [], []
        self.interrupt = self.unavailable = self.bad_platform = None
        self.enterContext(patch.object(publish, "run", side_effect=self.command))
        self.enterContext(patch.object(release, "read", return_value="Release notes"))
        self.enterContext(patch.object(release, "manifest", side_effect=lambda tag: {
            "version": self.version, "channel": release.channel(self.version, tag)}))

    def stage(self, version="1.9.2"):
        self.version, self.tag = version, "v" + version
        self.dist, images = self.root / "release-dist", self.root / "release-images"
        self.dist.mkdir()
        images.mkdir()
        for name in release.assets(version):
            if not name.endswith(".oci.tar"):
                (self.dist / name).write_bytes(name.encode())
        data = dict(release.manifest(self.tag), commit=self.sha)
        (self.dist / "release.json").write_text(json.dumps(data))
        for name in release.IMAGES:
            layout = self.root / name
            digest = self.versions[name] = image(layout, name, version, self.sha)
            release.oci.pack(layout, self.dist / release.oci.filename(name), digest, version)
            (images / name).write_text(digest + "\n")
        release.bundle(self.dist, self.tag, self.sha, images)

    def command(self, *args):
        if args[0] == "git":
            return f"{'f' * 40}\t{args[-2]}\n{self.remote}\t{args[-1]}"
        if args[:2] == ("gh", "api"):
            self.assertEqual(args[2:4], ("--paginate", "--slurp"))
            self.assertIn("/releases?", args[-1])
            return json.dumps([[], self.rows])
        if args[:3] == ("oras", "repo", "tags"):
            self.assertEqual(args[3:5], ("--format", "json"))
            name = args[-1].split("/")[-1]
            if name == self.unavailable:
                raise subprocess.CalledProcessError(1, args)
            return json.dumps({"tags": list(self.tags[name])})
        if args[:2] == ("oras", "resolve"):
            name, label = args[-1].split("/")[-1].split(":")
            return self.tags[name][label]
        if args[0] == "docker" and args[3] == "inspect":
            ref = args[4].split("/")[-1]
            if "@" in ref:
                name, digest = ref.split("@")
            else:
                name, label = ref.split(":")
                digest = self.tags[name][label]
            arches = ["amd64"] if name == self.bad_platform else ["amd64", "arm64"]
            return json.dumps({"digest": digest, "manifests": [
                {"platform": {"os": "linux", "architecture": a}} for a in arches]})
        self.writes.append(args)
        if args[0] == "docker":
            self.assertEqual(args[3], "create")
            name, digest = args[-1].split("/")[-1].split("@")
            for label in args[5:-1:2]:
                self.tags[name][label.rsplit(":", 1)[1]] = digest
            self.lose_response("image")
        elif args[2] == "create":
            self.assertIn("--draft", args)
            self.assertIn("--verify-tag", args)
            self.rows.append({"tag_name": self.tag, "draft": True, "prerelease": "--prerelease" in args,
                              "name": args[args.index("--title") + 1], "target_commitish": args[args.index("--target") + 1],
                              "body": args[args.index("--notes") + 1], "assets": []})
            self.lose_response("draft")
        elif args[2] == "upload":
            self.assertNotIn("--clobber", args)
            for path in map(Path, args[6:]):
                self.rows[-1]["assets"].append({"name": path.name, "size": path.stat().st_size,
                                                "state": "uploaded", "digest": "sha256:" + release.digest(path)})
                self.lose_response("archive" if path.name.endswith(".oci.tar") else "asset")
        else:
            self.assertEqual(args[2], "edit")
            self.assertTrue(all(self.version in tags for tags in self.tags.values()))
            self.rows[-1]["draft"] = False
            self.lose_response("publish")

    def lose_response(self, step):
        if step == self.interrupt:
            self.interrupt = None
            raise TimeoutError(step)

    def promote(self):
        publish.publish(self.dist, self.tag, self.sha)

    def test_resume_after_lost_acknowledgements_and_repeat(self):
        self.stage()
        if shutil.which("sha256sum"):
            subprocess.run(["sha256sum", "--check", "--strict", "--quiet", release.CHECKSUMS],
                           cwd=self.dist, check=True)
        for self.interrupt in ("draft", "asset", "archive", "image", "publish"):
            with self.assertRaises(TimeoutError):
                self.promote()
        self.promote()
        self.assertEqual(len(self.rows), 1)
        self.assertEqual(len(self.rows[0]["assets"]), 14)
        data = json.loads((self.dist / "release.json").read_text())
        self.assertEqual(data["images"], self.versions)
        self.assertEqual(set(data["image_archives"]), release.IMAGES)
        for name in release.IMAGES:
            archive = f"{name}.oci.tar"
            self.assertEqual(data["image_archives"][name],
                             {"file": archive, "sha256": release.digest(self.dist / archive)})
        self.assertFalse(self.rows[0]["draft"])
        for tags in self.tags.values():
            self.assertEqual(set(tags), {self.version, "sha-aaaaaaa", "1.9", "latest"})
        self.writes.clear()
        self.promote()
        self.assertFalse(self.writes)

    def test_preview_leaves_latest_alone(self):
        self.stage("2.0.0-rc.1")
        self.promote()
        self.assertTrue(self.rows[0]["prerelease"])
        self.assertIn("--latest=false", self.writes[-1])
        self.assertTrue(all(set(t) == {self.version, "sha-aaaaaaa"} for t in self.tags.values()))

    def test_backport_cannot_rollback_either_alias(self):
        self.stage()
        self.rows.append({"tag_name": "v1.10.0", "draft": False, "prerelease": False})
        for tags in self.tags.values():
            tags["1.9.10"] = tags["1.9"] = "sha256:" + "b" * 64
        self.promote()
        self.assertIn("--latest=false", self.writes[-1])
        for tags in self.tags.values():
            self.assertEqual(tags["1.9"], tags["1.9.10"])
            self.assertNotIn("latest", tags)

    def test_only_a_newer_patch_can_advance_its_minor_line(self):
        self.stage()
        for tags in self.tags.values():
            tags["1.10.0"] = tags["latest"] = "sha256:" + "b" * 64
            tags["1.9.1"] = tags["1.9"] = "sha256:" + "c" * 64
        self.promote()
        for tags in self.tags.values():
            self.assertEqual(tags["1.9"], tags[self.version])
            self.assertEqual(tags["latest"], tags["1.10.0"])
        self.assertTrue(any("--latest=false" in args for args in self.writes))

    def test_conflicting_tag_created_during_upload_is_preserved(self):
        self.stage()
        conflict = "sha256:" + "d" * 64

        def race(step):
            if step == "asset":
                self.tags["lampos-web"][self.version] = conflict

        with patch.object(self, "lose_response", side_effect=race), self.assertRaisesRegex(ValueError, "Immutable"):
            self.promote()
        self.assertTrue(self.rows[0]["draft"])
        self.assertEqual(self.tags["lampos-web"][self.version], conflict)
        self.assertFalse(any(args[0] == "docker" for args in self.writes))

    def test_rejects_moved_tags_incomplete_images_conflicts_and_failed_reads_before_writes(self):
        self.stage()
        for attr, value in (("remote", "b" * 40), ("bad_platform", "lampos-web"), ("unavailable", "lampos-web")):
            with patch.object(self, attr, value), self.assertRaises((ValueError, subprocess.CalledProcessError)):
                self.promote()
        for tag in (self.version, "sha-aaaaaaa", "latest"):
            with patch.dict(self.tags["lampos-web"], {tag: "sha256:" + "b" * 64}), self.assertRaises(ValueError):
                self.promote()
        self.assertFalse(self.writes)

    def test_rejects_different_assets_missing_files_and_mismatched_commit(self):
        self.stage()
        self.promote()
        self.writes.clear()
        row = self.rows[0]
        for fields in ({"body": "Another build"}, {"assets": row["assets"][:-1]}, {"prerelease": True},
                       {"tag_name": "v1.0.0"}, {"name": "Another release"}, {"target_commitish": "d" * 40}):
            with patch.dict(row, fields), self.assertRaises(ValueError):
                self.promote()
        for state in ({"digest": "sha256:" + "f" * 64}, {"state": "starter"}, {"digest": None}):
            with patch.dict(row["assets"][0], state), self.assertRaises(ValueError):
                self.promote()
        with self.assertRaises(ValueError):
            publish.publish(self.dist, self.tag, "b" * 40)
        (self.dist / "order-demo.html").write_bytes(b"changed")
        with self.assertRaisesRegex(ValueError, "checksum"):
            self.promote()
        (self.dist / "order-demo.html").unlink()
        with self.assertRaisesRegex(ValueError, "exactly"):
            self.promote()
        self.assertFalse(self.writes)

    def test_rejects_missing_extra_or_swapped_archives_before_writes(self):
        self.stage()
        original = self.dist / "lampos.oci.tar"
        extra = self.dist / "other.oci.tar"
        shutil.copyfile(original, extra)
        with self.assertRaisesRegex(ValueError, "exactly"):
            self.promote()
        extra.unlink()
        original.unlink()
        with self.assertRaisesRegex(ValueError, "exactly"):
            self.promote()
        shutil.copyfile(self.dist / "lampos-web.oci.tar", original)
        with self.assertRaisesRegex(ValueError, "staged index"):
            self.promote()
        self.assertFalse(self.writes)

    def test_existing_archive_with_the_same_name_and_different_bytes_is_preserved(self):
        self.stage()
        self.interrupt = "archive"
        with self.assertRaises(TimeoutError):
            self.promote()
        self.writes.clear()
        asset = self.rows[0]["assets"][-1]
        self.assertTrue(asset["name"].endswith(".oci.tar"))
        asset["digest"] = "sha256:" + "0" * 64
        with self.assertRaisesRegex(ValueError, "asset conflicts"):
            self.promote()
        self.assertFalse(self.writes)

    def test_malformed_inventory_or_unresolved_fixed_tag_never_authorizes_publication(self):
        self.stage()
        self.tags["lampos"][self.version] = "bad-digest"
        with self.assertRaisesRegex(ValueError, "Invalid digest"):
            self.promote()

        def incomplete(*args):
            if args[:3] == ("oras", "repo", "tags"):
                return '{"tags": null}'
            return self.command(*args)

        with patch.object(publish, "run", side_effect=incomplete), self.assertRaisesRegex(ValueError, "inventory"):
            self.promote()
        self.assertFalse(self.writes)


if __name__ == "__main__":
    unittest.main()
