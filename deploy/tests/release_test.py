"""Contract checks for the source release, Git tag and preview channel."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import yaml

DEPLOY = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(DEPLOY))
import release


class ReleaseTest(unittest.TestCase):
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
                             [f"{k}={expected[k]}" for k in ("version", "channel")])

    def test_preview_does_not_publish_stable_aliases(self):
        jobs = yaml.safe_load(release.read(".github/workflows/release.yml"))["jobs"]
        for name in ("containers", "binaries", "chart", "github-release"):
            self.assertIn("metadata", jobs[name]["needs"])
        tags, = [s["with"] for s in jobs["containers"]["steps"] if s.get("id") == "meta"]
        self.assertIn("latest=false", tags["flavor"])
        aliases = [t for t in tags["tags"].splitlines() if "major" in t or "latest" in t]
        self.assertEqual(len(aliases), 2)
        for alias in aliases:
            self.assertIn("enable=${{ needs.metadata.outputs.channel == 'stable' }}", alias)
        publish = jobs["github-release"]["steps"][-1]["run"]
        self.assertIn("--prerelease", publish)
        self.assertIn("--latest=false", publish)
        self.assertIn("--verify-tag", publish)


if __name__ == "__main__":
    unittest.main()
