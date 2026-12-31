"""Run released clients and their HTTP tests against this checkout's Gateway."""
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

from test_contracts import ROOT, gateway


# The package version alone cannot identify a released source tree.
BASELINES = {
    "v1.3.0": "1fbcafc71d1d550d7f3a23c98175287e01350955",
    "v1.4.0": "07f06767fc28c95d2889dd8121b53ea94947b6a1",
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


def run_clients(sdk: Path, url: str, fixture: dict[str, str], env: dict[str, str]) -> None:
    env = {**env, **fixture, "LAMP_SDK_GATEWAY": url, "NO_PROXY": "localhost,127.0.0.1",
           "no_proxy": "localhost,127.0.0.1"}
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
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(("LAMP_", "SDK_", "OTEL_")) and k not in ("NODE_PATH", "NODE_OPTIONS")}
    with tempfile.TemporaryDirectory(prefix="lampos-compat-") as directory:
        work = Path(directory)
        binary = args.lampd
        if not binary:
            binary = work / ("lampd.exe" if os.name == "nt" else "lampd")
            subprocess.run(["go", "build", "-o", str(binary), "./cmd/lampd"], cwd=ROOT, check=True)
        for tag_name, commit in BASELINES.items():
            if args.baseline and args.baseline != tag_name:
                continue
            release = work / tag_name
            release.mkdir()
            sdk = extract_clients(release, tag_name, commit)
            print(f"Testing released SDKs from {tag_name} ({commit})", flush=True)
            npm = shutil.which("npm.cmd" if os.name == "nt" else "npm")
            if not npm:
                raise RuntimeError("Install Node.js and npm before running the SDK compatibility check")
            ts = sdk / "typescript"
            subprocess.run([npm, "ci", "--ignore-scripts", "--no-audit", "--no-fund", "--include=dev"],
                           cwd=ts, env=env, check=True, timeout=120)
            subprocess.run(["node", "node_modules/typescript/bin/tsc", "-p", "tsconfig.json"],
                           cwd=ts, env=env, check=True, timeout=90)
            with gateway(release, binary.resolve()) as (url, fixture):
                run_clients(sdk, url, fixture, env)


if __name__ == "__main__":
    main()
