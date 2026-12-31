"""Offline guard checks. No Docker daemon or Kubernetes context is needed."""
import contextlib
import io
import json
import os
from pathlib import Path
import ssl
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

import yaml

from kube_delivery import APP, RELEASE, budget_ready, sample_route, scale, values
from kube_lab import CHART, DOCKER_GUARD, ROOT, Lab, check_context, checked_metrics


class LifecycleGuardTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)
        with patch.dict(os.environ, {"KUBECONFIG": "/other/config", "DOCKER_HOST": "tcp://remote",
                                     "DOCKER_CONTEXT": "remote", "HELM_KUBECONTEXT": "other"}):
            self.lab = Lab(self.path, contextlib.ExitStack())

    def test_existing_context_cannot_supply_a_target(self):
        self.assertEqual(self.lab.env["KUBECONFIG"], str(self.path / "config"))
        self.assertEqual(self.lab.env["DOCKER_HOST"], "unix:///var/run/docker.sock")
        self.assertNotIn("DOCKER_CONTEXT", self.lab.env)
        self.assertNotIn("HELM_KUBECONTEXT", self.lab.env)
        with self.assertRaisesRegex(RuntimeError, "verified local node"):
            self.lab.kube("get", "pods")
        with self.assertRaisesRegex(RuntimeError, "verified local node"):
            self.lab.helm("list")

    def test_workflow_is_manual_read_only_and_uses_a_fresh_runner(self):
        workflow = yaml.load((ROOT / ".github/workflows/cluster-rehearsal.yml").read_text(), Loader=yaml.BaseLoader)
        self.assertEqual(workflow["on"], "workflow_dispatch")
        self.assertEqual(workflow["permissions"], {"contents": "read"})
        job, = workflow["jobs"].values()
        self.assertIn("github.event.repository.default_branch", job["if"])
        self.assertEqual(job["runs-on"], "ubuntu-24.04")
        checkout, run = job["steps"]
        self.assertRegex(checkout["uses"], r"^actions/checkout@[a-f0-9]{40}$")
        self.assertEqual(checkout["with"]["persist-credentials"], "false")
        self.assertTrue(run["run"].startswith("env -i "))
        self.assertIn("bash deploy/tests/kube_runner.sh", run["run"])
        self.assertNotIn("secrets.", str(workflow))

    def test_disruption_budget_must_track_current_healthy_replicas(self):
        for count in (1, 2):
            status = {"observedGeneration": 3, "expectedPods": count, "currentHealthy": count,
                      "desiredHealthy": 1, "disruptionsAllowed": count - 1}
            pdb = {"metadata": {"generation": 3}, "status": status}
            self.assertTrue(budget_ready(pdb, count))
            for key in status:
                self.assertFalse(budget_ready(dict(pdb, status={**status, key: status[key] - 1}), count), key)

    def test_ci_samples_separate_counts_from_raw_command_output(self):
        self.lab.samples = io.StringIO()
        metric = {"resource": {"name": "cpu", "current": {"averageUtilization": 10}}}
        hpa = {"status": {"currentMetrics": [metric], "currentReplicas": 1, "desiredReplicas": 1,
                          "conditions": [{"type": "ScalingActive", "status": "True"}]}}
        pdb = {"metadata": {"generation": 3}, "status": {"observedGeneration": 3, "expectedPods": 1,
               "currentHealthy": 1, "desiredHealthy": 1, "disruptionsAllowed": 0}}
        self.lab.get = Mock(side_effect=[hpa, {"status": {"availableReplicas": 1}}, pdb, hpa])
        scale(self.lab, 1)
        metric["resource"]["current"]["averageUtilization"] = "private text"
        with self.assertRaisesRegex(RuntimeError, "Invalid CPU"):
            scale(self.lab, 1)
        command = subprocess.CompletedProcess(["kubectl"], 1, "private output", "private error")
        with patch("kube_lab.subprocess.run", return_value=command), self.assertRaises(RuntimeError):
            self.lab.cmd("kubectl", "get", "pods")
        samples = self.lab.samples.getvalue()
        self.assertIn("CPU utilization 10%", samples)
        self.assertIn("PDB disruptions allowed 0", samples)
        self.assertIn("kubectl exited with status 1", samples)
        self.assertNotIn("private", samples)

    def test_bff_probe_checks_the_gateway_role_and_does_not_repeat_a_request(self):
        for status, body, result in (
            (200, b'{"roles":["gateway"]}', "ready"),
            (200, b'{"roles":["runtime"]}', "wrong backend"),
            (200, b'{"message":"private text"}', "invalid capabilities"),
            (503, b'{"code":"draining","detail":"private text"}', "HTTP 503 (draining)"),
        ):
            client = Mock()
            response = client.getresponse.return_value
            response.status = status
            response.read.return_value = body
            self.assertEqual(sample_route(self.lab, APP, client), result)
            client.request.assert_called_once_with(
                "GET", f"/api/v1/namespaces/{self.lab.name}/services/{APP}:http/proxy/bff/v1/system/Capabilities")

    def test_wrong_cluster_endpoint_or_login_method_aborts(self):
        name = "kind-" + self.lab.name
        cfg = {"current-context": name, "contexts": [{"name": name, "context": {"cluster": name, "user": name}}],
               "clusters": [{"name": name, "cluster": {"server": "https://127.0.0.1:23456",
                                                        "certificate-authority-data": "unused"}}],
               "users": [{"name": name, "user": {"client-certificate-data": "unused", "client-key-data": "unused"}}]}
        self.lab.config.write_text(json.dumps(cfg))
        check_context(self.lab.config, self.lab.name, 23456)
        for cluster, port in (("different", 23456), (self.lab.name, 34567)):
            with self.assertRaises(RuntimeError):
                check_context(self.lab.config, cluster, port)
        cfg["users"][0]["user"]["exec"] = {"command": "unexpected"}
        self.lab.config.write_text(json.dumps(cfg))
        with self.assertRaisesRegex(RuntimeError, "login method"):
            check_context(self.lab.config, self.lab.name, 23456)
        with self.assertRaisesRegex(RuntimeError, "release asset"):
            checked_metrics(self.lab.config)

    def test_kind_guard_limits_before_start_and_rejects_unknown_networks(self):
        guard = self.path / "guard"
        guard.write_text(DOCKER_GUARD)
        env = dict(self.lab.env, LAB_DOCKER="/bin/echo", LAB_NAME="unit", LAB_NODE="test-image",
                   LAB_LAUNCH=str(self.path / "launching"))

        def run(network="unit", port="127.0.0.1", node="unit-control-plane"):
            return subprocess.run([sys.executable, guard, "run", "--name", node, "--net", network,
                                   f"--publish={port}:24137:6443/TCP", "test-image"],
                                  env=env, text=True, capture_output=True)
        result = run()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse((self.path / "launching").exists())
        for key in ("--cpus=2.5", "--memory=2560m", "--pull=never", "--label=io.lampos.delivery-test=unit"):
            self.assertIn(key, result.stdout.split())
        for kwargs in ({"network": "kind"}, {"port": "0.0.0.0"}, {"node": "other"}):
            self.assertNotEqual(run(**kwargs).returncode, 0)

    def test_rollout_diagnostics_classify_failures_without_logging_response_data(self):
        for status, raw, result in (
            (200, b"", "ready"),
            (503, b'{"error":"gateway_unavailable"}', "HTTP 503 (gateway_unavailable)"),
            (503, b'{"message":"no endpoints available for service X"}', "HTTP 503 (no endpoints available)"),
            (502, b"private text", "HTTP 502"),
        ):
            self.lab.probe = Mock(return_value=(status, raw))
            self.assertEqual(sample_route(self.lab, APP), result)
            self.lab.probe.assert_called_once()
        for error, result in ((TimeoutError(), "API timeout"), (ssl.SSLError(), "API TLS failure")):
            self.lab.probe = Mock(side_effect=error)
            self.assertEqual(sample_route(self.lab, APP), result)

    def test_cleanup_waits_for_docker_run_to_register_its_node(self):
        marker = self.path / "launching"
        marker.touch()
        node = {"Name": "/" + self.lab.node, "Config": {"Labels": {"io.x-k8s.kind.cluster": self.lab.name}}}
        self.lab.cmd = Mock(side_effect=["own-container", json.dumps([node]), ""])
        with patch("kube_lab.time.sleep", side_effect=lambda _: marker.unlink()):
            self.lab.remove_node()
        self.lab.cmd.assert_called_with("docker", "rm", "-fv", "own-container")

    def test_exercise_overrides_do_not_enable_public_routes_or_other_roles(self):
        result = subprocess.run(["helm", "template", RELEASE, str(CHART), "-f", "-"],
                                input=json.dumps(values(self.lab.prefix)), env=self.lab.env,
                                text=True, capture_output=True, check=True)
        docs = [doc for doc in yaml.safe_load_all(result.stdout) if doc]
        self.assertFalse(set(row["kind"] for row in docs) & {"Ingress", "Secret", "ServiceMonitor"})
        for item in docs:
            if item["kind"] == "Service":
                self.assertEqual(item["spec"]["type"], "ClusterIP")
        containers = [row["spec"]["template"]["spec"]["containers"][0] for row in docs if row["kind"] == "Deployment"]
        self.assertEqual({container["name"] for container in containers}, {"gateway", "app"})
        for container in containers:
            self.assertTrue(container["image"].startswith(self.lab.prefix + "/"))
            self.assertEqual(container["imagePullPolicy"], "Never")
        hpa, = [row["spec"] for row in docs if row["kind"] == "HorizontalPodAutoscaler"]
        self.assertEqual((hpa["minReplicas"], hpa["maxReplicas"]), (1, 2))
        self.assertEqual(hpa["behavior"], {"scaleDown": {"stabilizationWindowSeconds": 30}})


if __name__ == "__main__":
    unittest.main()
