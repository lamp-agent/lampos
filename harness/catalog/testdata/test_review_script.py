"""Exercise the published quality-review entry point using snapshot inputs."""
import json
import subprocess
import sys
import unittest
from pathlib import Path


SCRIPT = Path(__file__).resolve().parents[1] / "skills/rigorous-code-review/scripts/review.py"


def run_snapshot(request):
    return subprocess.run(
        [sys.executable, "-I", str(SCRIPT)], input=json.dumps(request), text=True,
        capture_output=True, timeout=5, check=False,
    )


class ReviewScriptTest(unittest.TestCase):
    def test_diff_search_and_exact_assertions(self):
        result = run_snapshot({
            "before": "open()\nwork()", "after": "open()\nclose()",
            "find": "close", "assertions": [
                {"line": 2, "equals": "close()"}, {"line": 3, "equals": "later()"},
            ],
        })
        self.assertEqual(result.returncode, 0, result.stderr)
        output = json.loads(result.stdout)
        self.assertEqual(output["matching_lines"], [2])
        self.assertIn("-work()\n+close()", output["diff"])
        self.assertFalse(output["repository_tests_run"])
        self.assertEqual(output["assertions"], [{"line": 2, "passed": True}, {"line": 3, "passed": False}])

    def test_bounded_diff_marks_truncation(self):
        result = run_snapshot({"before": "", "after": ("x" * 400 + "\n") * 76})
        self.assertEqual(result.returncode, 0, result.stderr)
        data = json.loads(result.stdout)
        self.assertTrue(data["truncated"])
        self.assertLessEqual(len(data["diff"].encode()), 16384)

    def test_rejects_unsupported_and_oversized_inputs(self):
        for extra in [{"path": "outside"}, {"command": "echo x"}, {"after": "x" * 32001},
                      {"after": "x\0"}, {"assertions": [{"line": True, "equals": "before"}]}]:
            with self.subTest(key=next(iter(extra))):
                result = run_snapshot({"before": "", "after": "", **extra})
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(result.stdout, "")
                self.assertEqual(result.stderr.strip(), "invalid snapshot request")


if __name__ == "__main__":
    unittest.main()
