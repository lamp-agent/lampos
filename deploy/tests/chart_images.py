"""Exercise the real Helm renderer with a release digest map and a private mirror."""
import json
from pathlib import Path
import subprocess
import unittest

import yaml


CHART = Path(__file__).resolve().parents[1] / "helm" / "lampos"
SERVICES = yaml.safe_load((CHART / "values.yaml").read_text(encoding="utf-8"))["services"]
IMAGES = sorted({service["image"] for service in SERVICES.values()})
PINS = {image: f"sha256:{i:064x}" for i, image in enumerate(IMAGES, 1)}


def render(**overrides):
    return subprocess.run(
        ["helm", "template", "lamp", str(CHART), "-f", str(CHART / "values-production.yaml"), "-f", "-"],
        input=json.dumps({"global": overrides}), text=True, capture_output=True, timeout=30,
    )


class ImageSelectionTest(unittest.TestCase):
    def test_private_mirror_and_pins(self):
        result = render(imageRegistry="mirror.example/team", imagePullSecrets=["team.access", "backup"],
                        imageDigests=PINS)
        self.assertEqual(result.returncode, 0, result.stderr)
        seen = set()
        for row in yaml.safe_load_all(result.stdout):
            if not row or row["kind"] != "Deployment":
                continue
            pod = row["spec"]["template"]["spec"]
            self.assertEqual(pod["imagePullSecrets"], [{"name": "team.access"}, {"name": "backup"}])
            service, = pod["containers"]
            name = SERVICES[service["name"]]["image"]
            self.assertEqual(service["image"], f"mirror.example/team/{name}@{PINS[name]}")
            seen.add(service["name"])
        self.assertEqual(seen, {"gateway", "runtime", "realtime", "app", "scheduler", "evolved", "web"})

    def test_tag_override_without_pull_credentials(self):
        result = render(imageTag="1.2.3")
        self.assertEqual(result.returncode, 0, result.stderr)
        pods = [r["spec"]["template"]["spec"] for r in yaml.safe_load_all(result.stdout)
                if r and r["kind"] == "Deployment"]
        self.assertEqual(len(pods), 7)
        for pod in pods:
            self.assertNotIn("imagePullSecrets", pod)
            self.assertTrue(pod["containers"][0]["image"].endswith(":1.2.3"))

    def test_ambiguous_and_incomplete_settings_fail_before_deployment(self):
        for overrides in (
            {"imageDigests": {"lampos": PINS["lampos"]}},
            {"imageDigests": {**PINS, "lampos": "sha256:ffee"}},
            {"imageDigests": PINS, "imageTag": "latest"},
            {"imagePullSecrets": [""]}, {"imagePullSecrets": ["wrong/namespace"]},
            {"imagePullSecrets": "typo"}, {"imagePullSecrets": [{"name": "hidden"}]},
        ):
            with self.subTest(settings=overrides):
                result = render(**overrides)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("global.image", result.stderr)


if __name__ == "__main__":
    unittest.main()
