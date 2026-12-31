"""Print a Markdown comparison for one complete, passing fixed-load matrix."""

import argparse
from collections import defaultdict
from hashlib import sha256
import json
import math
from pathlib import Path
from statistics import median
from types import SimpleNamespace

from runtime_capacity import PROTOCOL, TENANTS, plan, stimulus, trials
from verify_runtime_soak import HEX, integer, metrics, require


def validated(raw):
    remaining = iter(raw.splitlines())

    def read(kind, trial=None, replicas=None):
        line = next(remaining, None)
        require(line, "missing " + kind)
        row = json.loads(line)
        require(row["protocol"] == PROTOCOL and row["kind"] == kind and row.get("passed", True) is True,
                "failed or out-of-order " + kind)
        if trial is not None:
            require((row["trial"], row["replicas"]) == (trial, replicas), "unexpected replica or round")
        return row

    cfg = read("config")
    n = cfg["runs"]
    require(cfg["soak_seconds"] == 0 and cfg["tenant_mix"] == [4, 1] and cfg["model"] == "scripted_stream" and
            cfg["topology"] == "single_host_loopback" and integer(n) and 5 <= n <= 2000 and n % 5 == 0 and
            1 <= cfg["rounds"] <= 9 and 1 <= cfg["rate"] <= 200, "expected a fixed-load matrix")
    nodes = cfg["replicas"]
    require(nodes and len(set(nodes)) == len(nodes) and set(nodes) <= {1, 2, 4, 8}, "unexpected replica counts")
    require(all(HEX.fullmatch(cfg["binaries_sha256"][name]) for name in
                ("lamp-runtime", "lamp-gateway", "lamp-scheduler")), "missing binary digests")
    expected_input = stimulus(plan(1, n, cfg["seed"]))
    groups, databases = defaultdict(list), set()
    for trial, count in trials(SimpleNamespace(**cfg)):
        start = read("stack", trial, count)
        require(start["cross_tenant_reads_denied"] is True, "isolation check missing")
        databases.add((start["postgres"]["version"], start["postgres"]["max_connections"], start["valkey"]["version"]))
        r = read("window", trial, count)
        require(r["passed"] and r["batch"] == 1 and r["distinct_receipts"] and not r["protocol_errors"] and
                not r["failed_checks"] and r["stimulus_sha256"] == expected_input, "inconsistent delivery evidence")
        require(start["valkey"]["generation_sha256"] == r["valkey"]["generation_sha256"], "cache replaced")
        require(r["database"] == dict(runs=n, completed=n, outbox_rows=n, delivered=n), "SQL totals disagree")
        require(set(r["per_tenant"]) == set(TENANTS) and metrics(r, n, 0) == sum(
            metrics(r["per_tenant"][tenant], n * share // 5, cfg["min_on_time"] / 100)
            for tenant, share in zip(TENANTS, (4, 1))), "tenant totals disagree")
        calls = r["per_worker_model_calls"]
        require(set(calls) == {f"runtime-{i}" for i in range(count)} and all(map(integer, calls.values())) and
                sum(calls.values()) == n and sum(v > 0 for v in calls.values()) == r["serving_replicas"] and
                (not cfg["require_all_workers"] or r["serving_replicas"] == count), "worker coverage mismatch")
        require(r["elapsed_s"] >= n / cfg["rate"] - 1e-6 and abs(r["confirmed_per_s"] * r["elapsed_s"] - n)
                <= .001 * (r["elapsed_s"] + 1), "invalid throughput")
        require(r["sample_count"] > 0 and all(integer(r["sampled_peak"][k]) for k in
                ("queued", "outbox", "pg_clients", "runtime_rss_bytes")) and
                math.isfinite(r["service_cpu_s"]) and r["service_cpu_s"] >= 0, "missing resource measurements")
        audit = read("audit", trial, count)
        require(audit["passed"] and audit["runs"] == audit["outbox_rows"] == audit["expected_with_warmup"] == n + 5,
                "incomplete audit")
        groups[count].append(r)
    require(len(databases) == 1, "inconsistent storage settings")
    recovery = None
    if not cfg["skip_recovery"]:
        recovery = read("recovery")
        require(recovery["passed"] and recovery["signal"] == "SIGKILL" and recovery["trigger"] == "TOOL_DISPATCHING" and
                recovery["review"] == "uncertain_side_effect_recovery" and
                recovery["epochs"][1] == recovery["epochs"][0] + 1 and recovery["committed_effects"] == 1 and
                math.isfinite(recovery["to_recovery_review_ms"]) and recovery["to_recovery_review_ms"] >= 0 and
                recovery["wire_attempts"] == 2 and recovery["total_credits"] == 7, "invalid recovery proof")
    summary = read("summary")
    require(summary["passed"] and not summary["qualified_72h"] and
            summary["recovery"] == ("passed" if recovery else "skipped") and next(remaining, None) is None,
            "expected one complete finite matrix")
    return cfg, groups, recovery


def render(raw):
    cfg, groups, recovery = validated(raw)
    result = [
        f"Offered {cfg['runs']} tasks at {cfg['rate']}/s in each of {cfg['rounds']} rounds per configuration. "
        f"Each Runtime had {cfg['workers']} workers. The model delay was {cfg['model_ms']} ms.",
        "",
        "| Replicas | Active (min) | Completed / offered | Throughput/s | P50 / P95 / P99 ms | "
        "On time (worst tenant) | SQL clients | Queued | Outbox | Runtime MiB | CPU s |",
        "| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for count, rows in sorted(groups.items()):
        def peak(key):
            return max(r["sampled_peak"][key] for r in rows)

        completed = sum(r["confirmed"] for r in rows)
        latency = " / ".join(f"{median(r['end_to_end_ms'][k] for r in rows):.1f}" for k in ("p50", "p95", "p99"))
        slow = min(t["within_slo_fraction"] for r in rows for t in r["per_tenant"].values())
        result.append(f"| {count} | {min(r['serving_replicas'] for r in rows)} | "
                      f"{completed} / {cfg['runs'] * len(rows)} | {median(r['confirmed_per_s'] for r in rows):.2f} | "
                      f"{latency} | {slow:.1%} | {peak('pg_clients')} | {peak('queued')} | {peak('outbox')} | "
                      f"{peak('runtime_rss_bytes') / (1 << 20):.1f} | {median(r['service_cpu_s'] for r in rows):.2f} |")
    result.extend(["", f"On time means signed delivery within {cfg['slo_ms']} ms of the scheduled offer. "
                   "Throughput, latency percentiles and total service CPU time are medians of window values. "
                   "SQL clients, queue depth, pending deliveries and combined Runtime RSS are sampled maxima.", ""])
    if recovery:
        result.append(f"The separate takeover reached review after {recovery['to_recovery_review_ms']:.1f} ms. "
                      "Two attempts committed one credit.")
    else:
        result.append("The separate takeover check was skipped.")
    result.extend(["", "Report SHA-256 `" + sha256(raw).hexdigest() + "`"])
    return "\n".join(result)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    try:
        print(render(parser.parse_args().report.read_bytes()))
    except (ValueError, TypeError, KeyError, AttributeError, IndexError, OSError, OverflowError) as exc:
        parser.error(f"cannot summarize this matrix ({type(exc).__name__})")
