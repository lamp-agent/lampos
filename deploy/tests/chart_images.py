"""Exercise image selection and scheduling against the real Helm renderer."""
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


class PlacementTest(unittest.TestCase):
    def render(self, settings, success=True, version="1.32.8"):
        result = subprocess.run(
            ["helm", "template", "east", str(CHART), "--kube-version", version, "-f", "-"],
            input=json.dumps(settings), text=True, capture_output=True, timeout=30,
        )
        if not success:
            self.assertNotEqual(result.returncode, 0)
            return result.stderr
        self.assertEqual(result.returncode, 0, result.stderr)
        return [row for row in yaml.safe_load_all(result.stdout) if row]

    def test_development_uses_cluster_placement_and_hpa_defaults(self):
        for doc in self.render({}):
            if doc["kind"] == "Deployment":
                self.assertNotIn("topologySpreadConstraints", doc["spec"]["template"]["spec"])
                self.assertNotIn("minReadySeconds", doc["spec"])
                self.assertNotIn("lifecycle", doc["spec"]["template"]["spec"]["containers"][0])
            if doc["kind"] == "HorizontalPodAutoscaler":
                self.assertNotIn("behavior", doc["spec"])

    def test_autoscaling_does_not_reset_replicas_or_affect_siblings(self):
        behavior = {"scaleDown": {"stabilizationWindowSeconds": 30}}
        docs = self.render({
            "scheduling": {"topologySpread": {"topologyKeys": ["kubernetes.io/hostname"],
                                                "whenUnsatisfiable": "DoNotSchedule"}},
            "services": {"gateway": {"hpa": {"behavior": behavior}},
                         "app": {"hpa": {"enabled": False}, "replicas": 3}},
        })
        by_kind = {(row["kind"], row["metadata"]["name"]): row["spec"] for row in docs if "spec" in row}
        self.assertEqual(by_kind["HorizontalPodAutoscaler", "east-lampos-gateway"]["behavior"], behavior)
        self.assertNotIn("behavior", by_kind["HorizontalPodAutoscaler", "east-lampos-runtime"])
        self.assertNotIn("replicas", by_kind["Deployment", "east-lampos-gateway"])
        self.assertNotIn(("HorizontalPodAutoscaler", "east-lampos-app"), by_kind)
        self.assertEqual(by_kind["Deployment", "east-lampos-app"]["replicas"], 3)
        for role in SERVICES:
            name = "east-lampos-" + role
            spec = by_kind["Deployment", name]
            constraint, = spec["template"]["spec"]["topologySpreadConstraints"]
            self.assertEqual(constraint["whenUnsatisfiable"], "DoNotSchedule")
            self.assertEqual(constraint["labelSelector"], spec["selector"])
            self.assertEqual(constraint["labelSelector"]["matchLabels"], by_kind["Service", name]["selector"])

    def test_invalid_spread_and_unusable_hpas_fail_locally(self):
        for keys in (["zone", "zone"], [""], "node"):
            error = self.render({"scheduling": {"topologySpread": {"topologyKeys": keys}}}, False)
            self.assertIn("scheduling.topologySpread", error)
        for overrides in ({"minReplicas": 4, "maxReplicas": 1}, {"maxReplicas": 0},
                          {"targetCPUUtilizationPercentage": -1}, {"behavior": "wrong"}):
            error = self.render({"services": {"runtime": {"hpa": overrides}}}, False)
            self.assertIn("services.runtime.hpa", error)
        for resources in ({"requests": {"cpu": "0m"}},
                          {"requests": {"cpu": None}, "limits": {"cpu": None}}):
            error = self.render({"services": {"app": {"resources": resources}}}, False)
            self.assertIn("positive CPU request", error)

    def test_pre_stop_preserves_the_grace_period_and_older_api_compatibility(self):
        rollout = {"scheduling": {"minReadySeconds": 5, "preStopSeconds": 5}}
        for version in ("1.29.0", "1.30.0", "1.32.8"):
            rows = self.render(rollout, version=version)
            for spec in (row["spec"] for row in rows if row["kind"] == "Deployment"):
                self.assertEqual(spec["minReadySeconds"], 5)
                container, = spec["template"]["spec"]["containers"]
                if version == "1.29.0":
                    self.assertNotIn("lifecycle", container)
                else:
                    self.assertEqual(container["lifecycle"], {"preStop": {"sleep": {"seconds": 5}}})
        for options in ({"minReadySeconds": -1}, {"preStopSeconds": "5s"}, {"preStopSeconds": 45}):
            self.assertIn("scheduling.", self.render({"scheduling": options}, False))


if __name__ == "__main__":
    unittest.main()
