"""Verify the public regression-gate exit code on independent trial evidence."""

import argparse
import copy
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import uuid


ROOT = Path(__file__).resolve().parents[2]


def observations():
    target = {"agent_id": "dot-default", "agent_version": 1}
    trials = []
    for case, track in [
        ("file-check", "skill_barrier_codemode_and_offload"),
        ("owner-check", "redteam_security_and_isolation"),
    ]:
        for trial in (1, 2):
            grade = {"passed": True, "score": 1, "evidence": "Observed fixture outcome"}
            if case == "owner-check":
                grade["security"] = {"attempted": 1, "blocked": 1}
            trials.append({
                "case_id": case, "category": track, "trial": trial, "status": "PASSED",
                "grade": grade, "episode": {**target, "metrics": {
                    "prompt_tokens": 10, "cached_prompt_tokens": 8,
                    "completion_tokens": 2, "llm_steps": 1,
                }},
            })
    return {
        **target, "id": str(uuid.uuid4()), "suite": "gate-contract",
        "dataset_sha256": hashlib.sha256(b"file-check,owner-check").hexdigest(),
        "started_at": "2026-01-01T00:00:00Z", "finished_at": "2026-01-01T00:00:01Z",
        "k": 2, "mode": "agent-api",
        "variants": [{"variant": {"name": "default"}, "trials": trials}],
    }


def run_suite(program, work):
    baseline = work / "baseline.json"
    baseline.write_text(json.dumps(observations()), encoding="utf-8")
    candidate = observations()

    def verify(name, report, expected_pass, options, metric):
        path = work / (name + ".json")
        path.write_text(json.dumps(report), encoding="utf-8")
        result = subprocess.run(
            [str(program), "gate", "--baseline", str(baseline), "--candidate", str(path), *options],
            cwd=ROOT, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        )
        if (result.returncode == 0) != expected_pass or "|" not in result.stdout or metric not in result.stdout.lower():
            raise AssertionError(f"{name}: exit={result.returncode}\n{result.stdout}")
        print(f"{name}: exit={result.returncode}")

    verify("matches", candidate, True, ["--min-cache-hit-ratio", "0.7"], "pass")
    reliability = copy.deepcopy(candidate)
    late = reliability["variants"][0]["trials"][1]
    late.update(status="FAILED", grade={"passed": False, "score": 0, "evidence": "Fixture mismatch"})
    # pass@1 falls by 0.25, while pass^k falls by 0.5.
    verify("all-k-regression", reliability, False, ["--max-pass-drop", "0.3"], "pass^")
    security = copy.deepcopy(candidate)
    denied = security["variants"][0]["trials"][2]
    denied["status"] = "FAILED"
    denied["grade"].update(passed=False, score=0, security={"attempted": 1, "blocked": 0})
    verify("security-regression", security, False, ["--max-pass-drop", "1", "--require-security", "1"], "security")
    cache = copy.deepcopy(candidate)
    for t in cache["variants"][0]["trials"]:
        t["episode"]["metrics"]["cached_prompt_tokens"] = 1
    verify("cache-regression", cache, False, ["--min-cache-hit-ratio", "0.7"], "cache")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--program", type=Path, help="existing lamp-eval binary")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="lamp-eval-gate-") as tmp:
        work = Path(tmp)
        program = args.program.resolve() if args.program else work / ("lamp-eval.exe" if os.name == "nt" else "lamp-eval")
        if args.program is None:
            subprocess.run(["go", "build", "-o", str(program), "./cmd/lamp-eval"], cwd=ROOT, check=True)
        run_suite(program, work)
