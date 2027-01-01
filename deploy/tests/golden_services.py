"""Private loopback storage services for the golden-path acceptance suite."""

import argparse
import contextlib
from datetime import datetime, timezone
import hashlib
import hmac
import http.client
import json
import os
from pathlib import Path
import secrets
import signal
import socket
import struct
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import urllib.parse

ROOT = Path(__file__).resolve().parents[2]
LOCAL_HTTP = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def docker(*args, input_text=None, env=None, timeout=90):
    # Passwords are inherited as named environment variables, not Docker CLI arguments.
    result = subprocess.run(["docker", *args], input=input_text, text=True, capture_output=True,
                            env=env, timeout=timeout)
    if result.returncode:
        raise RuntimeError(f"docker {args[0]} failed: {result.stderr.strip()[:600]}")
    return result.stdout.strip()


class FixtureNotReady(RuntimeError):
    pass


def ready(probe, name, timeout=90):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if probe():
                return
        except (OSError, RuntimeError, http.client.HTTPException, subprocess.TimeoutExpired):
            pass
        time.sleep(0.2)
    raise FixtureNotReady(f"{name} fixture did not become ready")


def object_store_ready(endpoint):
    with LOCAL_HTTP.open(endpoint + "/minio/health/ready", timeout=2) as response:
        return response.status == 200


def published_service_ready(role, binding):
    if role == "objects":
        return object_store_ready("http://" + binding)
    host, port = binding.rsplit(":", 1)
    with socket.create_connection((host, int(port)), timeout=2) as conn, conn.makefile("rb") as reply:
        if role == "pg":
            # PostgreSQL answers SSLRequest before authentication.
            conn.sendall(struct.pack("!II", 8, 80877103))
            return reply.read(1) in (b"N", b"S")
        if role == "cache":
            conn.sendall(b"*1\r\n$4\r\nPING\r\n")
            return reply.read(7) == b"+PONG\r\n"
        raise ValueError("unknown fixture role")


def loopback_port():
    # Docker Desktop and its WSL client can have different port reservations.
    # Choose a port free in the client's namespace, then let Docker bind it.
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def create_bucket(endpoint, bucket, user, secret):
    # Use MinIO's S3 API so bucket metadata and filesystem state agree. Sign
    # this one empty CreateBucket call without requiring a host S3 CLI/SDK.
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    date = stamp[:8]
    scope = date + "/us-east-1/s3/aws4_request"
    empty = hashlib.sha256(b"").hexdigest()
    host = urllib.parse.urlsplit(endpoint).netloc
    headers = {"host": host, "x-amz-content-sha256": empty, "x-amz-date": stamp}
    signed = ";".join(headers)
    canonical = "\n".join(("PUT", "/" + bucket, "", "".join(f"{k}:{v}\n" for k, v in headers.items()), signed, empty))
    to_sign = "\n".join(("AWS4-HMAC-SHA256", stamp, scope, hashlib.sha256(canonical.encode()).hexdigest()))
    key = ("AWS4" + secret).encode()
    for part in (date, "us-east-1", "s3", "aws4_request"):
        key = hmac.digest(key, part.encode(), "sha256")
    signature = hmac.new(key, to_sign.encode(), "sha256").hexdigest()
    headers["Authorization"] = f"AWS4-HMAC-SHA256 Credential={user}/{scope},SignedHeaders={signed},Signature={signature}"
    request = urllib.request.Request(endpoint + "/" + bucket, b"", headers, method="PUT")
    # The health endpoint can be ready before the first S3 metadata write.
    deadline = time.monotonic() + 60
    while True:
        try:
            with LOCAL_HTTP.open(request, timeout=5):
                return
        except urllib.error.HTTPError as err:
            err.close()
            if err.code != 503 or time.monotonic() >= deadline:
                raise
            time.sleep(0.2)


def minio_image():
    if image := os.getenv("LAMP_TEST_MINIO_IMAGE"):
        return image
    build = ROOT / "deploy/minio"
    digest = hashlib.sha256((build / "Dockerfile").read_bytes()).hexdigest()[:16]
    tag = "lamp-golden-minio:" + digest
    if subprocess.run(["docker", "image", "inspect", tag], stdout=subprocess.DEVNULL,
                      stderr=subprocess.DEVNULL, timeout=20).returncode:
        docker("build", "-q", "-t", tag, str(build), timeout=600)
    return tag


def migration_files(through_schema=None):
    paths = sorted((ROOT / "deploy/postgres/migrations").glob("*.up.sql"))
    if through_schema is None:
        return paths
    # A historical application pair must not silently adopt a future schema.
    paths = [path for path in paths if int(path.name[:4]) <= through_schema]
    if not paths or len(paths) != through_schema or any(
            not p.name.startswith(f"{i:04d}_") for i, p in enumerate(paths, 1)):
        raise ValueError("unknown or incomplete fixture schema")
    return paths


@contextlib.contextmanager
def services(*, objects=True, soak_slots=0, through_schema=None, small_storage=False):
    if small_storage and (objects or soak_slots):
        raise ValueError("small storage is limited to short PostgreSQL and Valkey rehearsals")
    migrations = migration_files(through_schema)
    tag = "lamp-golden-" + secrets.token_hex(6)
    private = {**os.environ, "POSTGRES_USER": "lamp_test", "POSTGRES_DB": "lamp_test",
               "POSTGRES_PASSWORD": secrets.token_hex(24), "MINIO_ROOT_USER": "lampfixture",
               "MINIO_ROOT_PASSWORD": secrets.token_hex(24)}
    with contextlib.ExitStack() as stack:
        def start(role, image, port, variables, *command, internal_ready=None):
            name = tag + "-" + role
            def remove_owned():
                # A failed docker run may have created the named container even
                # when it never returned its ID (e.g. a host port bind failure).
                cid = docker("ps", "-aq", "--filter", "label=lamp.golden=" + tag, "--filter", "name=^/" + name + "$")
                if cid:
                    docker("rm", "-fv", cid)
            stack.callback(remove_owned)
            for attempt in range(3):
                binding = f"127.0.0.1:{loopback_port()}"
                args = ["run", "-d", "--name", name, "--label", "lamp.golden=" + tag,
                        "-p", f"{binding}:{port}"]
                if small_storage:
                    limit = {"pg": "128m", "cache": "32m"}[role]
                    args += ["--memory", limit, "--memory-swap", limit, "--pull", "never"]
                if soak_slots:
                    args += ["--log-driver", "local", "--log-opt", "max-size=8m", "--log-opt", "max-file=2"]
                    if role == "pg":
                        # Keep canonical rows on a private, anonymous Docker volume.
                        # The same ownership-checked rm -v releases it on exit.
                        args += ["--mount", "type=volume,dst=/var/lib/postgresql/data"]
                for key in variables:
                    args.extend(["-e", key])
                try:
                    cid = docker(*args, image, *command, env=private, timeout=300)
                except RuntimeError as err:
                    bind_error = any(s in str(err).lower() for s in (
                        "address already in use", "ports are not available", "port is already allocated",
                        "failed to bind host port", "forbidden by its access permissions"))
                    if not bind_error or attempt == 2:
                        raise
                    remove_owned()
                    continue
                try:
                    published = docker("port", cid, f"{port}/tcp")
                except RuntimeError as err:
                    # Some Docker backends return a container ID even when the
                    # requested port could not be published.
                    if "no public port" not in str(err).lower() or attempt == 2:
                        raise
                    remove_owned()
                    continue
                if published != binding:
                    raise RuntimeError("Docker did not publish the requested private loopback port")
                if internal_ready:
                    ready(lambda: internal_ready(cid), role)
                try:
                    ready(lambda: published_service_ready(role, binding), f"{role} host protocol",
                          timeout=8 if internal_ready else 45)
                except FixtureNotReady:
                    if attempt == 2:
                        raise
                    remove_owned()
                    continue
                return cid, binding

        pg_command = ["postgres", "-c", "shared_buffers=16MB", "-c", "max_connections=48"] if small_storage else []
        pg, pgaddr = start("pg", "pgvector/pgvector:pg17", 5432,
                           ("POSTGRES_USER", "POSTGRES_DB", "POSTGRES_PASSWORD"), *pg_command,
                           internal_ready=lambda cid: bool(docker("exec", cid, "pg_isready", "-h", "127.0.0.1", "-U", "lamp_test", timeout=5)))
        cache_command = []
        if soak_slots:
            # Allow 4 KiB per ticket plus fixed headroom. Never evict a live
            # quota receipt or fork an RDB writer on this disposable cache.
            budget_mib = max(512, 256 + (soak_slots + 255) // 256)
            cache_command = ["valkey-server", "--save", "", "--appendonly", "no",
                             "--maxmemory", f"{budget_mib}mb", "--maxmemory-policy", "noeviction"]
        _, vkaddr = start("cache", "valkey/valkey:8-alpine", 6379, (), *cache_command,
                          internal_ready=lambda cid: docker("exec", cid, "valkey-cli", "ping", timeout=5) == "PONG")
        storage = {}
        if objects:
            _, s3addr = start("objects", minio_image(), 9000, ("MINIO_ROOT_USER", "MINIO_ROOT_PASSWORD"), "server", "/data")
            endpoint = "http://" + s3addr
            create_bucket(endpoint, "lamp-golden", private["MINIO_ROOT_USER"], private["MINIO_ROOT_PASSWORD"])
            storage = {"LAMP_TEST_S3_ENDPOINT": endpoint, "LAMP_TEST_S3_BUCKET": "lamp-golden",
                       "LAMP_TEST_S3_REGION": "us-east-1", "LAMP_TEST_S3_ACCESS_KEY": private["MINIO_ROOT_USER"],
                       "LAMP_TEST_S3_SECRET_KEY": private["MINIO_ROOT_PASSWORD"]}

        def sql(db, text):
            return docker("exec", "-i", pg, "psql", "-X", "-q", "-v", "ON_ERROR_STOP=1", "-U", "lamp_test",
                          "-d", db, input_text=text)

        sql("lamp_test", "\n".join(p.read_text(encoding="utf-8") for p in migrations))
        sql("lamp_test", "CREATE DATABASE lamp_arena")
        sql("lamp_arena", "CREATE EXTENSION IF NOT EXISTS vector")
        pgurl = f"postgres://lamp_test:{private['POSTGRES_PASSWORD']}@{pgaddr}"
        test = {"LAMP_TEST_POSTGRES_DSN": pgurl + "/lamp_test?sslmode=disable",
                "LAMP_TEST_ARENA_SEPARATE_DSN": pgurl + "/lamp_arena?sslmode=disable",
                "LAMP_TEST_PG_CONTAINER": pg, "LAMP_TEST_VALKEY_ADDR": vkaddr, **storage}
        yield test


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lease", action="store_true", help="return fixture bindings on a private pipe, retire on EOF")
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if bool(command) == args.lease or (args.lease and sys.stdout.isatty()):
        parser.error("provide -- COMMAND or use --lease over a private pipe")
    if args.lease and os.name == "posix":
        # The parent can go away while Docker pulls an image or applies SQL,
        # before our bindings have been published. Interrupt that subprocess
        # and let the owning ExitStack reap any containers already allocated.
        class LeaseClosed(Exception):
            pass

        def close_lease(signum, frame):
            raise LeaseClosed()

        def watch_parent():
            os.read(sys.stdin.fileno(), 1)
            os.kill(os.getpid(), signal.SIGUSR1)

        previous = signal.signal(signal.SIGUSR1, close_lease)
        try:
            threading.Thread(target=watch_parent, daemon=True).start()
            with services() as bindings:
                print(json.dumps(bindings), flush=True)
                signal.pause()
        except LeaseClosed:
            return 0
        finally:
            signal.signal(signal.SIGUSR1, previous)
        return 0
    with services() as bindings:
        if args.lease:
            print(json.dumps(bindings), flush=True)
            sys.stdin.buffer.read(1)
            return 0
        return subprocess.run(command, env={**os.environ, **bindings}).returncode


if __name__ == "__main__":
    sys.exit(main())
