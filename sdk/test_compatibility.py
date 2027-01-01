"""Exercise released clients and in-flight SDK upgrades against this checkout's Gateway."""
from __future__ import annotations

import argparse
import io
import os
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path

from test_contracts import ROOT, SDK, gateway


# The package version alone cannot identify a released source tree.
BASELINES = {
    "v1.3.0": "1fbcafc71d1d550d7f3a23c98175287e01350955",
    "v1.4.0": "07f06767fc28c95d2889dd8121b53ea94947b6a1",
    "v1.5.0": "b8f8de6dda9249e3d9505b79546294db409f26f8",
    "v1.6.0": "872d2e2bee9ff7b2c03cd45158a205ae2a3ee89b",
    "v1.7.0": "7a779643a412107eab1c4de09cf01ae3e87b9894",
    "v1.7.1": "e7cd1bd89652a2e77541c066bc18ff9acb430cca",
    "v1.8.0": "c55a8926cabaca027ecef82e91e8b9aed5666b1a",
    "v1.9.0": "8d2ad2c2e234c0305caf00c8acc15a8f8efa9d9b",
    "v1.10.0": "33dae80a0f292ca6ccb7ec8dbcd1ffd7333cc616",
}
PYTHON_TESTS = (
    "tests.test_client.TestLamposClient.test_live_gateway",
    "tests.test_business.BusinessTests.test_business_gateway_and_signed_delivery",
    "tests.test_creator.CreatorTests.test_creator",
)
NODE_TESTS = (
    "lampd Gateway + Runtime admits, parks, resumes, streams and branches",
    "business room, service bearer, retry and signed Gateway redelivery",
    "creator publication and, on PostgreSQL, evaluation, app rotation and pinned RSI",
)


def extract_clients(work: Path, tag_name: str, commit: str) -> Path:
    git = ["git", "--no-replace-objects"]
    tag = subprocess.run([*git, "rev-parse", "--quiet", "--verify", f"refs/tags/{tag_name}^{{commit}}"],
                         cwd=ROOT, capture_output=True, text=True)
    if tag.returncode or tag.stdout.strip() != commit:
        raise RuntimeError(f"Expected the {tag_name} tag at {commit}. Fetch release tags before running this check.")
    # The archived live tests also import their original JSON fixtures and
    # webhook receiver. Never combine them with files from the current SDK.
    raw = subprocess.check_output([*git, "archive", "--format=tar", commit, "--",
                                   "sdk/python", "sdk/typescript", "sdk/contracts.json",
                                   "examples/business-sdk/receiver.py"], cwd=ROOT)
    with tarfile.open(fileobj=io.BytesIO(raw), mode="r:") as archive:
        archive.extractall(work, filter="data")
    return work / "sdk"


def build_typescript(ts: Path, env: dict[str, str]) -> Path:
    npm = shutil.which("npm.cmd" if os.name == "nt" else "npm")
    if not npm:
        raise RuntimeError("Install Node.js and npm before running the SDK compatibility check")
    subprocess.run([npm, "ci", "--ignore-scripts", "--no-audit", "--no-fund", "--include=dev"],
                   cwd=ts, env=env, check=True, timeout=120)
    subprocess.run(["node", "node_modules/typescript/bin/tsc", "-p", "tsconfig.json"],
                   cwd=ts, env=env, check=True, timeout=90)
    return ts / "dist" / "index.js"


def build_checkout(work: Path, env: dict[str, str]) -> Path:
    # Compile the working copy without relying on its version, HEAD, or a stale dist/.
    source, ts = SDK / "typescript", work / "checkout"
    shutil.copytree(source / "src", ts / "src")
    for name in ("package.json", "package-lock.json", "tsconfig.json"):
        shutil.copyfile(source / name, ts / name)
    return build_typescript(ts, env)


def run_handoffs(sdk: Path, released: Path, current: Path, url: str, env: dict[str, str]) -> None:
    commands = {
        "Python": [sys.executable, "-I", "-S", "-B", SDK / "compat_handoff.py", sdk / "python", SDK / "python"],
        "TypeScript": ["node", SDK / "compat_handoff.mjs", released, current],
    }
    for language, command in commands.items():
        result = subprocess.run([*command, url], cwd=sdk, env=env, stdout=subprocess.PIPE, text=True,
                                timeout=90, check=True)
        if result.stdout.splitlines() != ["handoff upgrade", "handoff rollback"]:
            raise AssertionError(f"Missing {language} upgrade or rollback evidence")
        print(f"{language} SDK upgrade and rollback passed", flush=True)


def run_clients(sdk: Path, url: str, fixture: dict[str, str], env: dict[str, str]) -> None:
    env = {**env, **fixture, "LAMP_SDK_GATEWAY": url}
    # -E and -S keep Python on the archived source and standard library.
    # Both suites can report a successful exit after skipping every live
    # case. Require positive evidence for all three paths in each language.
    python = subprocess.run([sys.executable, "-E", "-S", "-B", "-m", "unittest", "-v", *PYTHON_TESTS],
                            cwd=sdk / "python", env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            text=True, timeout=90)
    print(python.stdout, flush=True)
    python.check_returncode()
    if not re.search(rf"Ran {len(PYTHON_TESTS)} tests in .+\n\s*OK\s*\Z", python.stdout):
        raise AssertionError("The released Python SDK must complete every HTTP scenario")

    pattern = "^(" + "|".join(map(re.escape, NODE_TESTS)) + ")$"
    node = subprocess.run(["node", "--test", "--test-reporter=tap", "--test-name-pattern", pattern,
                           "test/client.test.mjs", "test/business.test.mjs", "test/creator.test.mjs"],
                          cwd=sdk / "typescript", env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                          text=True, timeout=120)
    print(node.stdout, flush=True)
    node.check_returncode()
    if f"# pass {len(NODE_TESTS)}" not in node.stdout.splitlines():
        raise AssertionError("The released TypeScript SDK must complete every HTTP scenario")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lampd", type=Path, help="Gateway binary to test, defaults to building ./cmd/lampd")
    parser.add_argument("--baseline", choices=BASELINES, help="Check one release. By default check all pinned tags.")
    args = parser.parse_args()
    root = subprocess.run(["git", "rev-parse", "--show-toplevel"], cwd=ROOT, capture_output=True, text=True)
    if root.returncode or not ROOT.samefile(root.stdout.strip()):
        raise RuntimeError("The compatibility check requires a Git checkout with the selected release tags.")
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(("LAMP_", "SDK_", "OTEL_")) and k not in ("NODE_PATH", "NODE_OPTIONS")}
    env["NO_PROXY"] = env["no_proxy"] = "localhost,127.0.0.1"
    with tempfile.TemporaryDirectory(prefix="lampos-compat-") as directory:
        work = Path(directory)
        clients = {}
        for tag, commit in BASELINES.items():
            if args.baseline and args.baseline != tag:
                continue
            (work / tag).mkdir()
            clients[tag] = extract_clients(work / tag, tag, commit)
        if not clients:
            raise RuntimeError("No pinned release selected")
        binary = args.lampd
        if not binary:
            binary = work / ("lampd.exe" if os.name == "nt" else "lampd")
            subprocess.run(["go", "build", "-o", str(binary), "./cmd/lampd"], cwd=ROOT, check=True)
        current = build_checkout(work, env)
        for tag, sdk in clients.items():
            print(f"Testing released SDKs from {tag} ({BASELINES[tag]})", flush=True)
            released = build_typescript(sdk / "typescript", env)
            with gateway(work / tag, binary.resolve(), canvas_read=True) as (url, fixture):
                run_clients(sdk, url, fixture, env)
                run_handoffs(sdk, released, current, url, env)


if __name__ == "__main__":
    main()
