"""Bounded, loopback-only Gateway → Runtime → Scheduler capacity and recovery exercise."""

import argparse
from collections import Counter
import contextlib
import hashlib
import json
import os
from pathlib import Path
import secrets
import select
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from unittest.mock import patch
import uuid

from golden_services import docker, services
from phase4_recovery import LOOPBACK, ROOT, base, call, check, cluster, free_ports, start, status
from runtime_capacity_load import AGENT, TENANTS, Receipts, attach_samples, drive, fixture, gate, plan, summarize
from verify_runtime_soak import FULL_SECONDS, PROTOCOL, Journal, slots, stimulus

POOL = 6
SAMPLE_S = 0.25


def emit(kind, **data):
    print(json.dumps({"protocol": PROTOCOL, "kind": kind, **data}, separators=(",", ":"),
                     sort_keys=True, allow_nan=False), flush=True)


def matrix(value):
    try:
        counts = [int(x) for x in value.split(",")]
    except ValueError as e:
        raise argparse.ArgumentTypeError("expected comma-separated replica counts") from e
    if len(set(counts)) != len(counts) or not set(counts) <= {1, 2, 4, 8}:
        raise argparse.ArgumentTypeError("use distinct counts from 1,2,4,8")
    return counts


def parse(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--replicas", type=matrix, default="1,2,4,8", help="independent Runtime processes per trial")
    p.add_argument("--runs", type=int, default=100, help="offers per window (multiple of 5)")
    p.add_argument("--rate", type=int, default=16, help="fixed offers per second")
    p.add_argument("--clients", type=int, default=16, help="maximum concurrent HTTP admissions")
    p.add_argument("--workers", type=int, default=2, help="dispatch workers per Runtime")
    p.add_argument("--model-ms", type=int, default=180, help="hold each local synthetic inference")
    p.add_argument("--slo-ms", type=int, default=2000, help="on-time threshold for both tenants")
    p.add_argument("--min-on-time", type=int, default=0, help="minimum percent within the SLO for each tenant")
    p.add_argument("--require-all-workers", action="store_true", help="require inference evidence from every replica")
    p.add_argument("--timeout", type=int, default=45, help="callback drain timeout in seconds per window")
    p.add_argument("--seed", type=int, default=701)
    p.add_argument("--rounds", type=int, default=1, help="independent matrices, alternating replica order")
    p.add_argument("--soak-seconds", type=int, default=0, help="continuous injection on one stack for this duration")
    p.add_argument("--skip-recovery", action="store_true", help="omit the separate two-Runtime crash exercise")
    opts = p.parse_args(argv)
    for name, low, high in (("runs", 5, 2000), ("rate", 1, 200), ("clients", 1, 64), ("workers", 1, 8),
                            ("model_ms", 0, 2000), ("slo_ms", 1, 120000), ("timeout", 5, 300),
                            ("soak_seconds", 0, FULL_SECONDS), ("seed", 0, 2**31 - 1),
                            ("rounds", 1, 9), ("min_on_time", 0, 100)):
        if not low <= getattr(opts, name) <= high:
            p.error(f"--{name.replace('_', '-')} must be in [{low}, {high}]")
    if opts.runs % 5:
        p.error("--runs must be a multiple of 5")
    if opts.soak_seconds and (len(opts.replicas) * opts.rounds != 1 or opts.runs / opts.rate > opts.soak_seconds or
                              slots(opts.soak_seconds, opts.rate, opts.runs) > 2_000_000):
        p.error("soak requires one replica count, at least one injection window and at most 2M offers")
    return opts


def ensure_local():
    check(sys.platform.startswith("linux"), "run on Linux with a local Docker engine")
    endpoint = docker("context", "inspect", "--format", "{{.Endpoints.docker.Host}}")
    check(endpoint.startswith("unix://") and os.environ.get("DOCKER_HOST", "unix://").startswith("unix://"),
          "the fixture requires a local Docker socket")


def trials(opts):
    for index in range(opts.rounds):
        for replicas in (opts.replicas if index % 2 == 0 else reversed(opts.replicas)):
            yield index + 1, replicas


def valkey_snapshot(addr):
    """Read global counters between windows on the private, empty-at-start instance."""
    host, port = addr.rsplit(":", 1)
    check(host == LOOPBACK, "expected loopback Valkey")
    with socket.create_connection((host, int(port)), timeout=3) as conn, conn.makefile("rb") as reply:
        conn.sendall(b"*1\r\n$4\r\nINFO\r\n")
        size = reply.readline(32)
        check(size.startswith(b"$") and 0 < int(size[1:]) <= 65536, "invalid Valkey INFO response")
        lines = reply.read(int(size[1:])).decode().splitlines()
    fields = dict(line.split(":", 1) for line in lines if ":" in line)
    values = {k: int(fields[k]) for k in ("connected_clients", "used_memory", "total_commands_processed",
                                          "keyspace_hits", "keyspace_misses", "uptime_in_seconds", "evicted_keys",
                                          "expired_keys", "used_memory_rss", "maxmemory")}
    values["maxmemory_policy"] = fields["maxmemory_policy"]
    values["oom_errors"] = int(fields.get("errorstat_OOM", "count=0").removeprefix("count="))
    values["version"] = fields.get("valkey_version", fields.get("redis_version", "unknown"))
    values["generation_sha256"] = hashlib.sha256(fields["run_id"].encode()).hexdigest()
    values["connected_clients"] -= 1  # exclude this sampler
    check(values["connected_clients"] > 0, "no service clients connected to Valkey")
    return values


class Observer:
    """Sample PostgreSQL once per interval over one dedicated psql connection."""

    def __init__(self, service, procs, addresses, cache):
        self.service, self.procs, self.addresses, self.cache = service, procs, addresses, cache
        self.serial = threading.Lock()
        self.psql = subprocess.Popen(
            ["docker", "exec", "-i", service, "psql", "-qXAt", "-U", "lamp_test", "-d", "lamp_test",
             "-v", "ON_ERROR_STOP=1"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)

    def query(self, sql, timeout=5):
        # Steady injection can sample while the previous window checks its receipts.
        with self.serial:
            self.psql.stdin.write(sql + ";\n")
            self.psql.stdin.flush()
            check(select.select([self.psql.stdout], [], [], timeout)[0], "database observer timed out")
            return json.loads(self.psql.stdout.readline())

    def valkey(self):
        return valkey_snapshot(self.cache)

    def close(self):
        with self.psql as child:
            child.stdin.close()
            try:
                child.wait(3)
            except subprocess.TimeoutExpired:
                child.kill()

    def snapshot(self):
        pg = self.query("""
            SELECT json_build_object('pg_clients', count(*),
                'active_queries', count(*) FILTER (WHERE state='active'),
                'lock_waiters', count(*) FILTER (WHERE wait_event_type='Lock'),
                'queued', (SELECT count(*) FROM agent_runs WHERE status='QUEUED'),
                'running', (SELECT count(*) FROM agent_runs WHERE status='RUNNING'),
                'outbox', (SELECT count(*) FROM outbox_events WHERE state IN ('PENDING','IN_FLIGHT')),
                'wal', pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0'::pg_lsn))
            FROM pg_stat_activity WHERE datname=current_database() AND pid<>pg_backend_pid()
                AND backend_type='client backend'""")
        for role, proc in self.procs.items():
            check(proc.poll() is None, f"{role} exited during sample")
            stats = Path(f"/proc/{proc.pid}/stat").read_text().split()
            key = "runtime" if role.startswith("runtime") else role
            metric = key + "_rss_bytes"
            pg[metric] = pg.get(metric, 0) + int(stats[23]) * os.sysconf("SC_PAGE_SIZE")
            pg["cpu_ticks"] = pg.get("cpu_ticks", 0) + int(stats[13]) + int(stats[14])
        pg["runner_rss_bytes"] = int(Path("/proc/self/stat").read_text().split()[23]) * os.sysconf("SC_PAGE_SIZE")
        return pg

    @contextlib.contextmanager
    def measure(self, on_sample=None):
        points, errors = [], []
        stop = threading.Event()

        def sample():
            points.append(self.snapshot())
            if on_sample is not None:
                on_sample()

        def poll():
            while not stop.wait(SAMPLE_S):
                try:
                    sample()
                except Exception as e:
                    errors.append(e)
                    return

        sample()
        thread = threading.Thread(target=poll, daemon=True)
        thread.start()
        try:
            yield points
        finally:
            stop.set()
            thread.join()
        if errors:
            raise errors[0]
        sample()

    def settle(self, rows):
        # Check only this batch's primary keys. Scanning every historical
        # table once per window would distort a multi-day run.
        runs = ",".join(f"'{uuid.UUID(q.run)}'" for q in rows if q.run) or "NULL"
        events = ",".join(f"'{uuid.UUID(q.event['event_id'])}'" for q in rows if q.event) or "NULL"
        expected = sum(bool(q.ack) for q in rows)
        end = time.monotonic() + 3
        while True:
            counts = self.query(f"""
                SELECT json_build_object('runs', count(distinct r.id),
                    'completed', count(distinct r.id) FILTER (WHERE r.status='COMPLETED'),
                    'outbox_rows', count(o.event_id),
                    'delivered', count(*) FILTER (WHERE o.state='DELIVERED' AND o.event_type='run.completed'))
                FROM agent_runs r LEFT JOIN outbox_events o ON o.run_id=r.id AND o.event_id IN ({events})
                WHERE r.id IN ({runs})""")
            if all(n == expected for n in counts.values()) or time.monotonic() >= end:
                return counts
            time.sleep(0.1)


def launch_stack(stack, work, bindings, nodes, credentials, evidence, workers, *, steady=False):
    # Fix the public admission path at node 0. Additional workers compete for
    # durable leases on the same primary independently of the ingress node.
    f = stack.enter_context(fixture(evidence))
    sched, *ports = free_ports(len(nodes) + 1)
    dsn = bindings["LAMP_TEST_POSTGRES_DSN"]
    common = {"LAMP_PGPOOL_MIN_CONNS": "0", "LAMP_PGPOOL_MAX_CONNS": str(POOL)}

    def configure(role, cfg, env):
        cfg["runtime_url"] = base(ports[0])
        cfg["scheduler_url"] = base(sched)
        if role != "runtime":
            return
        if steady:
            cfg["session_cache_ttl"] = "5m"
        env.update(common)
        cfg["durable"].update(lease_ttl="30s", heartbeat_interval="3s")
        cfg["dispatch"] = {"max_workers": workers}
        cfg["providers"]["endpoints"]["chat"]["max_concurrency"] = workers
        cfg["tenant_apps"] = []
        for tenant, key in credentials.items():
            var = "LAMP_CAPACITY_" + tenant.upper()
            env[var] = key
            env[var + "_SIGNER"] = evidence.keys[tenant]
            cfg["tenant_apps"].append({
                "id": tenant, "name": tenant, "api_key_env": var,
                "allowed_agent_ids": [AGENT], "daily_token_quota": 1_000_000_000,
                "webhook_url": base(f.server_port) + "/events/" + tenant,
                "webhook_signing_secret_env": var + "_SIGNER",
            })

    _, _, gateway, _, _, launch = cluster(stack, work, dsn, "capacity", f, configure, discard_logs=steady)
    scheduler_env = {k: v for k, v in os.environ.items() if not k.startswith("LAMP_")}
    scheduler_env.update(common, LAMP_POSTGRES_DSN=dsn,
                         LAMP_VALKEY_URL="redis://" + bindings["LAMP_TEST_VALKEY_ADDR"] + "/0",
                         LAMP_IDENTITY_JWKS_FILE=str(work / "keys/jwks.json"))
    # Isolate turn processing from idle memory maintenance over a 72-hour soak.
    settings = {"listen": f"{LOOPBACK}:{sched}", "memory_weave_idle_after": "168h"}
    procs = {"scheduler": start(stack, work, "scheduler", "scheduler", {"scheduler": settings}, scheduler_env,
                                 discard_logs=steady)}
    for name, port in zip(nodes, ports):
        procs[name] = launch("runtime", name, port)
    procs["gateway"] = launch("gateway", "gateway", gateway)
    addresses = {**dict(zip(nodes, ports)), "gateway": gateway, "scheduler": sched}
    observer = Observer(bindings["LAMP_TEST_PG_CONTAINER"], procs, addresses, bindings["LAMP_TEST_VALKEY_ADDR"])
    stack.callback(observer.close)
    return base(gateway) + "/v1/agent-api", observer


def warmup(api, headers, evidence, opts):
    rows = list(plan(0, 5, opts.seed))
    # The initial user and application setup can outlive an injection slot.
    drive(api, headers, evidence, rows, 5, len(rows), opts.timeout)
    check(not evidence.violations and all(q.result() == "ok" for q in rows),
          "warmup failed: " + str(Counter(q.result() for q in rows) + evidence.violations))
    for tenant in TENANTS:
        q = next(q for q in rows if q.tenant == tenant)
        endpoint = api + "/runs/" + q.run
        check(call(endpoint, headers=headers[tenant]).get("status") == "COMPLETED", "warmup run not completed")
        foreign = next(k for k in TENANTS if k != tenant)
        check(status(endpoint, headers=headers[foreign]) in (403, 404), "foreign tenant could read the run")


def measure(work, opts, trial, replicas, output=emit):
    nodes = [f"runtime-{i}" for i in range(replicas)]
    credentials = {k: secrets.token_hex(32) for k in TENANTS}
    headers = {k: {"X-Lamp-App-Key": v, "X-Lamp-User-ID": "same-subject"} for k, v in credentials.items()}
    evidence = Receipts({k: secrets.token_hex(32) for k in TENANTS}, nodes, opts.model_ms)
    scheduled = slots(opts.soak_seconds, opts.rate, opts.runs)
    with services(objects=False, soak_slots=scheduled) as bindings, patch.dict(os.environ, bindings), \
            contextlib.ExitStack() as stack:
        api, observer = launch_stack(stack, work, bindings, nodes, credentials, evidence, opts.workers,
                                     steady=bool(scheduled))
        warmup(api, headers, evidence, opts)
        pg = observer.query("""SELECT json_build_object('version', current_setting('server_version_num'),
                               'max_connections', current_setting('max_connections')::integer)""")
        if scheduled:
            from runtime_capacity_soak import exercise
            return exercise(api, headers, evidence, observer, pg, opts, output)
        output("stack", trial=trial, replicas=replicas, postgres=pg, valkey=observer.valkey(),
               cross_tenant_reads_denied=True)
        begin = time.monotonic()
        rows = list(plan(1, opts.runs, opts.seed))
        with observer.measure() as samples:
            elapsed = drive(api, headers, evidence, rows, opts.rate, opts.clients, opts.timeout)
        counts = observer.settle(rows)
        result = summarize(rows, elapsed, opts.slo_ms, evidence)
        attach_samples(result, samples)
        result.update(database=counts, valkey=observer.valkey(), stimulus_sha256=stimulus(rows))
        gate(result, opts, replicas)
        output("window", trial=trial, replicas=replicas, batch=1, live_seconds=round(time.monotonic() - begin, 3),
               **result)
        # A saturated client is an offer failure, not a lost SQL row.
        expected = 5 + result["accepted"]
        total = observer.query("""SELECT json_build_object(
            'runs', (SELECT count(*) FROM agent_runs WHERE origin='USER_TURN'),
            'outbox_rows', (SELECT count(*) FROM outbox_events))""")
        complete = all(n == expected for n in total.values())
        output("audit", trial=trial, replicas=replicas, expected_with_warmup=expected, passed=complete, **total)
        return result["passed"] and complete


def build(work):
    subprocess.run(["go", "build", "-mod=readonly", "-o", str(work) + "/",
                    "./cmd/lamp-gateway", "./cmd/lamp-runtime", "./cmd/lamp-scheduler", "./deploy/identity"],
                   cwd=ROOT, check=True, timeout=600)
    subprocess.run([str(work / "identity"), "-out", str(work / "keys")], cwd=ROOT, check=True, timeout=30)
    hashes = {}
    for name in ("lamp-gateway", "lamp-runtime", "lamp-scheduler"):
        with (work / name).open("rb") as binary:
            hashes[name] = hashlib.file_digest(binary, "sha256").hexdigest()
    return hashes


def main(argv=None):
    opts = parse(argv)
    ensure_local()
    with tempfile.TemporaryDirectory(prefix="lamp-runtime-capacity-") as folder:
        work = Path(folder)
        hashes = build(work)
        # Keep service audit files in this private run, even during recovery.
        clean = {k: v for k, v in os.environ.items() if not k.startswith(("LAMP_", "PG", "OTEL_"))}
        clean.update(XDG_CONFIG_HOME=str(work / "config"), NO_PROXY="127.0.0.1,localhost", no_proxy="127.0.0.1,localhost")
        with patch.dict(os.environ, clean, clear=True):
            report = Journal() if opts.soak_seconds else None
            output = report.emit if report else emit
            output("config", **vars(opts), pg_pool_limit_per_runtime=POOL, pg_sample_period_ms=SAMPLE_S * 1000,
                   topology="single_host_loopback", model="scripted_stream", tenant_mix=[4, 1],
                   session_cache_ttl_s=300 if report else 86400,
                   binaries_sha256=hashes, gomaxprocs=os.environ.get("GOMAXPROCS", "default"))
            passed = True
            for trial, replicas in trials(opts):
                passed &= measure(work, opts, trial, replicas, output)
            if not opts.skip_recovery:
                from runtime_capacity_recovery import exercise
                with services(objects=False) as bindings, patch.dict(os.environ, bindings):
                    output("recovery", **exercise(work, bindings["LAMP_TEST_POSTGRES_DSN"]))
            outcome = "skipped" if opts.skip_recovery else "passed"
            if report:
                report.finish(passed, outcome)
            else:
                emit("summary", passed=passed, recovery=outcome, qualified_72h=False)
            return 0 if passed else 1


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    try:
        sys.exit(main())
    except Exception as exc:
        # Keep raw errors and service startup logs out of portable JSONL evidence.
        emit("summary", passed=False, error=type(exc).__name__, qualified_72h=False)
        raise
