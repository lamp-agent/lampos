"""Compare the two idle-weave candidate plans in a private PostgreSQL 17 fixture."""

import json
import os
import signal
import statistics
import subprocess
import sys
from unittest.mock import patch

from golden_services import ROOT, docker, services
from phase4_recovery import check
from runtime_capacity import ensure_local


def emit(kind, **fields):
    print(json.dumps(dict(protocol="lamp-idle-weave-plan-v1", kind=kind, **fields),
                     separators=(",", ":"), sort_keys=True, allow_nan=False), flush=True)


def compare():
    ensure_local()
    clean = {k: v for k, v in os.environ.items() if not k.startswith(("LAMP_", "PG", "OTEL_"))}
    with patch.dict(os.environ, clean, clear=True), services(objects=False) as bindings:
        version = docker("exec", bindings["LAMP_TEST_PG_CONTAINER"], "psql", "-XqAt", "-U", "lamp_test",
                         "-d", "lamp_test", "-c", "SHOW server_version_num")
        check(int(version) // 10000 == 17, "expected PostgreSQL 17")
        emit("config", postgres=version, warmup_pairs=1, measured_pairs=10, idle_hours=168)
        result = subprocess.run(["go", "test", "-mod=readonly", "-p=1", "-parallel=1", "-count=1", "-timeout=180s", "-v",
                                 "-run=^TestIdleWeave(VisibleHeadAndLockedRows|CandidatePlan)$", "./scheduler"],
                                cwd=ROOT, env={**clean, **bindings, "LAMP_IDLE_WEAVE_PLAN": "1"},
                                text=True, stdout=subprocess.PIPE, timeout=300)
        check(result.returncode == 0 and all("--- PASS: TestIdleWeave" + name in result.stdout
              for name in ("VisibleHeadAndLockedRows", "CandidatePlan")), "idle-weave tests failed or skipped")
    cases = [json.loads(line.removeprefix("WEAVE_PLAN ")) for line in result.stdout.splitlines()
             if line.startswith("WEAVE_PLAN ")]
    summarize(cases)


def summarize(cases):
    for expected, scenario in enumerate(("fresh", "sparse")):
        rows = [row for row in cases if row["scenario"] == scenario]
        check(len(rows) == 10, "incomplete EXPLAIN series")
        for i, row in enumerate(rows, 1):
            check(row["pair"] == i and row["candidate_first"] == (i % 2 == 0) and
                  row["eligible"] == expected and row["set_difference"] == 0, "candidate difference")
            emit("pair", **row)
        metrics = {}
        for metric in ("execution_ms", "planning_ms", "plan_plus_execution_ms", "shared_blocks"):
            def value(cost):
                if metric == "plan_plus_execution_ms":
                    return cost["planning_ms"] + cost["execution_ms"]
                return cost[metric]
            before, after = (statistics.median(value(row[side]) for row in rows) for side in ("before", "candidate"))
            metrics[metric] = dict(before_median=round(before, 4), candidate_median=round(after, 4),
                                   before_over_candidate=round(before / after, 3) if after else None)
        emit("summary", scenario=scenario, pairs=len(rows), pulse_checked=True,
             indexed_pairs=sum(row["candidate"]["idle_index"] for row in rows), **metrics)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    compare()
