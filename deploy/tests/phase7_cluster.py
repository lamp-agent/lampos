"""Exercise two real Docker compute nodes, signed Hands, PostgreSQL 17 and MinIO.

Run on Linux from a checkout with Go, Docker, OpenSSL and curl (AWS SigV4).
Build the desktop and headless images as described in computer/README.md.
This creates its own loopback services, temporary CA, database and object bucket.
"""

import argparse
import base64
import contextlib
import datetime
import hashlib
import json
import os
import re
import secrets
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path
from urllib.parse import urlsplit

from phase4_recovery import ROOT, check, free_ports


def run(*args, env=None, stdin=None, timeout=120):
    proc = subprocess.run(args, cwd=ROOT, env=env, input=stdin, text=True,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=timeout)
    if proc.returncode:
        raise RuntimeError(f"{Path(args[0]).name} exited {proc.returncode}: {proc.stderr.strip()[-1000:]}")
    return proc.stdout.strip()


def wait(probe, description, live=(), timeout=75):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        for name, proc in live:
            check(proc.poll() is None, f"{name} exited before {description}")
        value = probe()
        if value:
            return value
        time.sleep(.25)
    raise AssertionError("timed out waiting for " + description)


def connectable(port):
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=.5):
            return True
    except OSError:
        return False


def launch(stack, work, name, args, env):
    log = stack.enter_context((work / (name + ".log")).open("w"))
    proc = subprocess.Popen(args, cwd=ROOT, env=env, stdout=log, stderr=log)

    def stop():
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=12)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=12)

    stack.callback(stop)
    return name, proc


def fixture_container(stack, name, image, inside_port, env, command=()):
    args = ["docker", "run", "--rm", "-d", "--name", name, "-p", f"127.0.0.1::{inside_port}"]
    cpus = os.sched_getaffinity(0)
    if len(cpus) == 1:
        # Honor a single-core taskset for the database and object store too.
        args.extend(["--cpuset-cpus", str(next(iter(cpus)))])
    for var in env:
        args.extend(["-e", var])
    ident = run(*args, image, *command, env=dict(os.environ, **env), timeout=240)
    check(re.fullmatch("[0-9a-f]{64}", ident), "Docker did not return a container ID")
    stack.callback(run, "docker", "rm", "-fv", ident)
    # WSL and Docker Desktop can have different host port reservations.
    # Let Docker allocate its loopback binding and verify the published address.
    bound = run("docker", "port", ident, f"{inside_port}/tcp")
    check(re.fullmatch(r"127[.]0[.]0[.]1:[0-9]+", bound), "unexpected Docker loopback binding")
    return int(bound.rsplit(":", 1)[1])


def certs(work, ids):
    def openssl(*args):
        run("openssl", *args)

    ca = work / "ca.pem"
    cakey = work / "ca.key"
    config = work / "openssl.cnf"
    config.write_text(f"[ca]\ndefault_ca=issuer\n[issuer]\ndatabase={work}/index\nserial={work}/serial\n"
                      f"new_certs_dir={work}\ndefault_md=sha256\npolicy=names\n[names]\ncommonName=supplied\n"
                      "[root]\nbasicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign,cRLSign\n")
    (work / "index").touch()
    (work / "serial").write_text("01\n")
    # A new fixture certificate is already valid when different hosts use it.
    # Its validity covers the test interval and modest wall-clock skew.
    now = datetime.datetime.now(datetime.timezone.utc)
    sign = ["ca", "-batch", "-notext", "-config", config, "-startdate",
            (now - datetime.timedelta(hours=1)).strftime("%Y%m%d%H%M%SZ"), "-enddate",
            (now + datetime.timedelta(hours=2)).strftime("%Y%m%d%H%M%SZ"), "-keyfile", cakey]
    openssl("req", "-new", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=lamp temporary cluster acceptance CA",
            "-keyout", cakey, "-out", work / "ca.csr")
    openssl(*sign, "-selfsign", "-extensions", "root", "-in", work / "ca.csr", "-out", ca)
    result = {}
    for name in ["controller", *ids]:
        uri = "lamp://cluster/controller" if name == "controller" else "lamp://cluster/node/" + name
        key, cert, req, ext = [work / (name + suffix) for suffix in (".key", ".pem", ".csr", ".ext")]
        ext.write_text("[leaf]\nbasicConstraints=critical,CA:FALSE\nextendedKeyUsage=serverAuth,clientAuth\n"
                       f"subjectAltName=IP:127.0.0.1,URI:{uri}\n")
        openssl("req", "-new", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=" + name, "-keyout", key, "-out", req)
        openssl(*sign, "-cert", ca, "-in", req, "-extfile", ext, "-extensions", "leaf", "-out", cert)
        result[name] = {"ca_file": str(ca), "cert_file": str(cert), "key_file": str(key)}
    return result


def sql(pg, text):
    return run("docker", "exec", "-i", pg, "psql", "-U", "postgres", "-d", "postgres", "-XqAt",
               "-v", "ON_ERROR_STOP=1", stdin=text)


def curl_ok(*args):
    return subprocess.run(["curl", "--noproxy", "*", "-fsS", "--max-time", "2", *args],
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0


def s3(method, url, user, key, dest):
    run("curl", "--noproxy", "*", "--fail", "--silent", "--show-error", "--max-time", "20",
        "--request", method, "--aws-sigv4", "aws:amz:us-east-1:s3", "--output", dest,
        "--config", "-", url, stdin=f'user = "{user}:{key}"\n')


def state(pg, owner, tier):
    # tenant is generated locally as hex and unique to this disposable database.
    row = sql(pg, f"SELECT record FROM computer_cluster_sandboxes WHERE owner_tenant='{owner}' AND tier='{tier}' "
                  "AND phase='';")
    return json.loads(row) if row else None


def local_guests(work, ids, clean):
    # Only use journals created by these two temporary node processes. Never
    # enumerate or prune global Docker objects by image or an unscoped label.
    leaked = []
    for node in ids:
        for path in sorted((work / node).glob("*/*.json")):
            spec = json.loads(path.read_text())["spec"]
            check(spec["node_id"] == node and re.fullmatch("[0-9a-f]{64}", path.stem), "unexpected node journal")
            label = "label=io.lamp.instance=" + path.stem
            for what, ls, rm in [("container", ["ps", "-aq"], ["rm", "-fv"]),
                                 ("volume", ["volume", "ls", "-q"], ["volume", "rm"])]:
                objects = run("docker", *ls, "--filter", label).splitlines()
                if objects and clean:
                    def remove():
                        current = run("docker", *ls, "--filter", label).splitlines()
                        if current:
                            # The daemon may already be finishing a fenced
                            # destroy whose RPC was interrupted by teardown.
                            subprocess.run(["docker", *rm, *current], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                        return not current
                    wait(remove, "test " + what + " cleanup", timeout=20)
                leaked.extend((what, o) for o in objects)
    return leaked


def exercise(opts, work, tag):
    a, b = (tag + suffix for suffix in ("-a", "-b"))
    pg, minio = tag + "-pg", tag + "-minio"
    ctrl_port, a_port, b_port, lease_port = free_ports(4)
    control_url = f"https://127.0.0.1:{ctrl_port}"
    store_user, store_key, pg_pass = "lampacceptance", secrets.token_hex(32), secrets.token_hex(32)
    plain_env = {k: v for k, v in os.environ.items() if not k.startswith("LAMP_")}
    tenant = uuid.uuid4().hex
    ident = work / "identity"
    ctl, client = work / "lamp-computerd", work / "phase7_client"
    run("go", "build", "-o", ctl, "./cmd/lamp-computerd")
    run("go", "build", "-o", client, "./deploy/tests/phase7_client")
    run("go", "run", "./deploy/identity", "-out", ident)
    auth = dict(plain_env, LAMP_IDENTITY_JWKS_FILE=str(ident / "jwks.json"))
    tls = certs(work, (a, b))

    def role(name):
        return dict(line.split("=", 1) for line in (ident / (name + ".env")).read_text().splitlines())

    helper_env = dict(auth, **role("runtime"), SSL_CERT_FILE=tls["controller"]["ca_file"],
                      LAMP_PHASE7_DIR=str(work), LAMP_PHASE7_HANDS_URL=control_url,
                      LAMP_PHASE7_TENANT=tenant, LAMP_PHASE7_USER="user", LAMP_PHASE7_SESSION=str(uuid.uuid4()),
                      LAMP_PHASE7_RUN=str(uuid.uuid4()), LAMP_PHASE7_PAYLOAD=secrets.token_hex(32),
                      LAMP_PHASE7_LEASE_LISTEN=f"127.0.0.1:{lease_port}")
    if opts.phase8:
        helper_env.update(LAMP_PHASE7_SESSION_A=helper_env["LAMP_PHASE7_SESSION"])
        for letter in "BC":
            helper_env["LAMP_PHASE7_SESSION_" + letter] = str(uuid.uuid4())
            helper_env["LAMP_PHASE7_RUN_" + letter] = str(uuid.uuid4())
    with contextlib.ExitStack() as stack:
        pg_port = fixture_container(stack, pg, opts.postgres_image, 5432, {"POSTGRES_PASSWORD": pg_pass})
        s3_port = fixture_container(stack, minio, opts.minio_image, 9000,
                          {"MINIO_ROOT_USER": store_user, "MINIO_ROOT_PASSWORD": store_key}, ["server", "/data"])
        object_url = f"http://127.0.0.1:{s3_port}"
        wait(lambda: subprocess.run(["docker", "exec", pg, "pg_isready", "-U", "postgres", "-h", "127.0.0.1"],
                                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0, "PostgreSQL")
        check(sql(pg, "SELECT current_setting('server_version_num')::int / 10000") == "17", "requires PostgreSQL 17")
        for migration in sorted((ROOT / "deploy/postgres/migrations").glob("*.up.sql")):
            sql(pg, migration.read_text())
        # This fixture supplies a lease verifier instead of running gateway login.
        # Provision the same authoritative owner binding before placement.
        sql(pg, f"INSERT INTO users(tenant_id,subject,tenant_subject,data_region) "
                f"VALUES(sha256(convert_to('{tenant}','UTF8')),'user',convert_to('{tenant}','UTF8'),'sg')")
        wait(lambda: curl_ok(object_url + "/minio/health/ready"), "MinIO")
        bucket = "lamp-phase7"
        s3("PUT", object_url + "/" + bucket, store_user, store_key, "/dev/null")
        if opts.phase8:
            policy = ('<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
                      '<Status>Enabled</Status></VersioningConfiguration>')
            run("curl", "--noproxy", "*", "--fail", "--silent", "--show-error", "--max-time", "20",
                "--request", "PUT", "--aws-sigv4", "aws:amz:us-east-1:s3", "--data-binary", policy,
                "--config", "-", object_url + "/" + bucket + "?versioning=",
                stdin=f'user = "{store_user}:{store_key}"\n')
        published = json.loads(run(client, "publish", env=dict(helper_env, LAMP_PHASE7_S3_URL=object_url,
            LAMP_PHASE7_BUCKET=bucket, LAMP_S3_ACCESS_KEY=store_user, LAMP_S3_SECRET_KEY=store_key)))
        helper_env["LAMP_PHASE7_BUNDLE"] = published["digest"]
        helper_env["LAMP_PHASE7_ALTERNATE_BUNDLE"] = published["alternate_digest"]
        # Registered before the processes, so the node journals cease changing
        # before any resources left by a partially failed launch are reclaimed.
        stack.callback(local_guests, work, (a, b), True)
        live = [launch(stack, work, "lease", [client, "serve-lease"], helper_env)]
        wait(lambda: connectable(lease_port), "signed lease checker", live)
        ports = {a: a_port, b: b_port}
        security = {"cpu_quota_millicores": 500, "memory_limit_mb": 512, "workspace_quota_mb": 64}
        if opts.phase8 and len(os.sched_getaffinity(0)) == 1:
            # A ready worker may be replenished while the previous worker
            # retires. Leave headroom for the personal generation on one vCPU.
            security["cpu_quota_millicores"] = 250
        ctrl = {"role": "control", "listen": f"127.0.0.1:{ctrl_port}", "tls": tls["controller"], "control": {
            "id": tag, "nodes": {n: f"https://127.0.0.1:{p}" for n, p in ports.items()},
            "job_dir": str(work / "jobs"), "runtime_url": f"http://127.0.0.1:{lease_port}",
            "heartbeat_ttl": "90s", "warm_idle_timeout": "8s", "cold_idle_timeout": "35s", "reap_interval": "250ms",
            "personal_security": security, "worker_security": security,
            "pool": {"fleet": tag, "data_region": "sg", "target_ready": 1, "max_workers": 2, "reconcile_interval": "250ms"}}}

        if opts.phase8:
            ctrl["control"].update(warm_idle_timeout="4s", cold_idle_timeout="12s")

        def process(name, cfg, env):
            path = work / (name + ".config.json")
            path.write_text(json.dumps(cfg))
            result = launch(stack, work, name, [ctl, "--cluster-config", path], env)
            live.append(result)
            return result

        def node(n):
            cfg = {"role": "node", "listen": f"127.0.0.1:{ports[n]}", "tls": tls[n], "node": {
                "id": n, "data_region": "sg", "state_dir": str(work / n), "driver": "docker_dev", "control_url": control_url,
                "desktop_image": opts.desktop_image, "worker_image": opts.worker_image, "worker_security": security,
                "heartbeat_interval": "1500ms", "capacity": {"cpu_millis": 3000, "memory_bytes": 3 << 30, "disk_bytes": 4 << 30},
                "s3": {"endpoint": object_url, "bucket": bucket, "region": "us-east-1"}}}
            return process(n, cfg, dict(plain_env, LAMP_CLUSTER_GUEST_KEY=base64.b64encode(secrets.token_bytes(32)).decode(),
                                        LAMP_S3_ACCESS_KEY=store_user, LAMP_S3_SECRET_KEY=store_key))

        def client_phase(name, **extra):
            start = time.monotonic()
            try:
                while True:
                    try:
                        result = json.loads(run(client, name, env=dict(helper_env, **extra), timeout=100))
                        break
                    except RuntimeError as exc:
                        refused = re.search(r"Hands returned HTTP (401|429)\b", str(exc))
                        read_proofs = ("marker", "read", "phase8-read", "phase8-purged", "phase8-clean")
                        if (not opts.retry_read_admission or name not in read_proofs or not refused
                                or time.monotonic() - start > 45):
                            raise
                        print(f"Retrying {name} after HTTP {refused[1]} with a fresh signed request", file=sys.stderr)
                        time.sleep(.5)
            except RuntimeError:
                print("Failed", name, "node capacities/charges/heartbeat ages:",
                      sql(pg, "SELECT node_id,cpu_capacity,memory_capacity,disk_capacity,reservations,reserved_cpu,"
                              "reserved_memory,reserved_disk,draining,clock_timestamp()-last_heartbeat FROM computer_nodes"))
                print("Sandbox tier/phase/source/target:", sql(pg, "SELECT tier,phase,record->'current',record->'target' "
                                                                  "FROM computer_cluster_sandboxes"))
                raise
            return result, (time.monotonic() - start) * 1000

        control_env = dict(auth, **role("computerd"),
                           LAMP_CLUSTER_PG_DSN=f"postgres://postgres:{pg_pass}@127.0.0.1:{pg_port}/postgres?sslmode=disable")
        controller = process("control", ctrl, control_env)
        def control_ready():
            return curl_ok("--cacert", tls["controller"]["ca_file"], control_url + "/healthz")
        wait(control_ready, "signed Hands listener", live)
        original = node(a)
        if opts.phase8:
            from phase8_workspace import verify
            return verify(pg, tenant, work, a, b, node, helper_env, role("gateway"), client_phase,
                          live, object_url + "/" + bucket, store_user, store_key)

        def schedulable(name):
            # Match the controller's admission predicate, including the upper
            # time bound. A VM clock correction can make a fresh beat future-dated.
            wait(lambda: sql(pg, f"SELECT count(*) FROM computer_nodes WHERE node_id='{name}' "
                             "AND data_region='sg' AND NOT draining AND last_heartbeat<=clock_timestamp() "
                             "AND last_heartbeat>clock_timestamp()-interval '90 seconds'") == "1",
                 "schedulable regional node", live)

        worker_times, client_times, worker_jobs = [], [], set()
        for trial in range(1, 4):
            wait(lambda: sql(pg, "SELECT count(*) FROM computer_pool_slots WHERE state='ready'") == "1",
                 "ready Docker worker", live)
            schedulable(a)
            worker, elapsed = client_phase("worker", LAMP_PHASE7_WORKER_TRIAL=str(trial))
            check(0 < worker["submit_to_receipt_ms"] <= elapsed and worker["job_id"] not in worker_jobs,
                  "worker timing or job identity did not match the trial")
            worker_jobs.add(worker["job_id"])
            worker_times.append(round(worker["submit_to_receipt_ms"], 1))
            client_times.append(round(elapsed, 1))
            print(f"Warm worker {trial} submit to completed receipt: {worker_times[-1]} ms", file=sys.stderr)
            wait(lambda: sql(pg, "SELECT count(*) FROM computer_pool_slots WHERE lease_key<>'' AND state='released'") == str(trial),
                 "single-use worker retirement", live)
        schedulable(a)
        client_phase("seed")
        source = state(pg, tenant, "HOT")
        check(source and source["current"]["node_id"] == a, "initial workspace was not created on A")
        node(b)
        wait(lambda: sql(pg, "SELECT count(*) FROM computer_nodes WHERE last_heartbeat>clock_timestamp()-interval '90 seconds'") == "2",
             "two fresh node heartbeats", live)
        warm = wait(lambda: state(pg, tenant, "WARM"), "verified WARM snapshot", live)
        snap = warm["snapshot"]
        location = urlsplit(snap["uri"])
        check(location.scheme == "s3" and location.netloc == bucket and re.fullmatch(r"/sandboxes/[a-f0-9]{64}/[a-f0-9]{64}/[a-f0-9]{64}\.tar\.zst", location.path), "snapshot outside private test bucket")
        archive = work / "verify.tar.zst"
        s3("GET", object_url + "/" + bucket + location.path, store_user, store_key, archive)
        check(archive.stat().st_size == snap["size"] and hashlib.sha256(archive.read_bytes()).hexdigest() == snap["sha256"],
              "stored compressed backup disagrees with the SQL receipt")
        schedulable(a)
        _, warm_ms = client_phase("marker")
        resumed = state(pg, tenant, "HOT")
        check(resumed and resumed["current"] == source["current"], "local wake did not reuse the WARM generation and reservation")
        wait(lambda: state(pg, tenant, "WARM"), "second idle pause after local resume", live)
        sql(pg, f"UPDATE computer_nodes SET draining=true WHERE node_id='{a}'")
        wait(lambda: state(pg, tenant, "COLD"), "source cold eviction", live)
        wait(lambda: sql(pg, f"SELECT reservations FROM computer_nodes WHERE node_id='{a}'") == "0", "A returned capacity", live)
        original[1].send_signal(signal.SIGTERM)
        check(original[1].wait(timeout=12) == 0, "A did not shut down cleanly")
        live.remove(original)
        schedulable(b)
        _, restore_ms = client_phase("read")
        dest = state(pg, tenant, "HOT")
        check(dest and dest["sandbox_id"] == source["sandbox_id"] and dest["current"]["node_id"] == b
              and dest["current"]["generation"] > source["current"]["generation"], "restore did not move to a new generation on B")
        client_phase("reattach")
        client_phase("wrong-owner")
        # The long-lived controller can answer from its own finished receipt.
        # A clean controller spool forces the exact original operation through
        # B's restored guest journal. Re-execution would append a second line.
        controller[1].terminate()
        check(controller[1].wait(timeout=12) == 0, "original controller did not shut down cleanly")
        live.remove(controller)
        ctrl["control"]["job_dir"] = str(work / "fresh-control-jobs")
        process("control-fresh", ctrl, control_env)
        wait(control_ready, "replacement signed Hands listener", live)
        client_phase("reattach-fresh")
        sql(pg, f"UPDATE computer_nodes SET draining=true WHERE node_id='{b}'")
        wait(lambda: state(pg, tenant, "COLD"), "B's final cold eviction", live)
        wait(lambda: sql(pg, "SELECT count(*) FROM computer_nodes WHERE draining AND reservations=0 AND reserved_cpu=0 "
                             "AND reserved_memory=0 AND reserved_disk=0") == "2", "all capacity returned", live)
        check(not local_guests(work, (a, b), False), "Docker containers or volumes remain after both nodes drained")
        for name, proc in reversed(live):
            proc.send_signal(signal.SIGTERM)
            if name != "lease":
                check(proc.wait(timeout=12) == 0, name + " did not shut down cleanly")
        return {"status": "passed", "driver": "docker_dev", "nodes": 2, "snapshot_bytes": snap["size"],
                "desktop_image_id": opts.desktop_image, "worker_image_id": opts.worker_image,
                "fresh_controller_guest_dedup": True,
                "source_generation": source["current"]["generation"], "restored_generation": dest["current"]["generation"],
                "worker_submit_to_receipt_ms": worker_times,
                "worker_submit_to_receipt_median_ms": statistics.median(worker_times),
                "warm_read_client_start_to_exit_ms": round(warm_ms, 1),
                "worker_client_start_to_exit_ms": client_times, "cold_read_client_start_to_exit_ms": round(restore_ms, 1)}


def main():
    def terminate(signum, frame):
        raise SystemExit(128 + signum)
    signal.signal(signal.SIGTERM, terminate)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--phase8", action="store_true",
                        help="Verify signed CAS dispatch, session workspaces, run pins, cold migration, purge, and reset")
    parser.add_argument("--postgres-image", default="pgvector/pgvector:pg17")
    parser.add_argument("--minio-image", default="lamp-cluster-minio:dev")
    parser.add_argument("--desktop-image", default="lamp-cluster-desktop:dev")
    parser.add_argument("--worker-image", default="lamp-cluster-worker:dev")
    parser.add_argument("--retry-read-admission", action="store_true",
                        help="On hosts with a stepping clock, retry refused 401/429 workspace reads for up to 45 seconds. "
                             "Worker submissions and access-denial checks remain single attempts.")
    opts = parser.parse_args()
    def image_id(name):
        digest = run("docker", "image", "inspect", "--format", "{{.Id}}", name)
        check(re.fullmatch(r"sha256:[a-f0-9]{64}", digest), "invalid Docker image ID")
        return digest
    # Use the selected bytes on both nodes even if a tag moves mid-run.
    opts.desktop_image = image_id(opts.desktop_image)
    opts.worker_image = image_id(opts.worker_image)
    with tempfile.TemporaryDirectory(prefix="lamp-phase7-") as tmp:
        try:
            result = exercise(opts, Path(tmp), "lamp7-" + uuid.uuid4().hex[:12])
        except Exception:
            # Production services log structured errors without credentials.
            for log in sorted(Path(tmp).glob("*.log")):
                print(log.name, log.read_text(errors="replace")[-1300:])
            raise
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
