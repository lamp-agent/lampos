"""Validate one LampOS release and emit metadata for its downloadable assets."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import tomllib

import yaml

import release_oci as oci


ROOT = Path(__file__).resolve().parents[1]
NUMBER = r"(?:0|[1-9][0-9]*)"
STABLE = rf"{NUMBER}\.{NUMBER}\.{NUMBER}"
VERSION = rf"{STABLE}(?:-(?:alpha|beta|rc)\.[1-9][0-9]*)?"
IMAGES = {"lampos", "lampos-app", "lampos-evolved", "lampos-scheduler", "lampos-web"}
CHECKSUMS = "SHA256SUMS.txt"


def read(path):
    return (ROOT / path).read_text(encoding="utf-8")


def match_one(path, pattern):
    matches = re.findall(pattern, read(path), re.MULTILINE)
    if len(matches) != 1:
        raise ValueError(f"Missing or ambiguous version in {path}")
    return matches[0]


def package_version(directory):
    path = ROOT / directory
    package = json.loads((path / "package.json").read_text(encoding="utf-8"))
    lock = json.loads((path / "package-lock.json").read_text(encoding="utf-8"))
    if not package["version"] == lock["version"] == lock["packages"][""]["version"]:
        raise ValueError(f"Outdated lockfile in {directory}")
    return package["version"]


def channel(version, tag):
    if not re.fullmatch(VERSION, version) or len(version) > 120:
        raise ValueError("Expected a stable X.Y.Z version or X.Y.Z-{alpha,beta,rc}.N")
    if tag is not None and tag != f"v{version}":
        raise ValueError(f"Tag {tag!r} does not match source version {version!r}")
    return "preview" if "-" in version else "stable"


def manifest(tag=None):
    version = match_one("pkg/lifecycle/release.go", r'^const ReleaseVersion = "([^"]+)"$')
    release_channel = channel(version, tag)
    chart = yaml.safe_load(read("deploy/helm/lampos/Chart.yaml"))
    if not version == package_version("web") == chart["version"] == chart["appVersion"]:
        raise ValueError("Align CLI, Web, chart and default image versions")
    sdk = tomllib.loads(read("sdk/python/pyproject.toml"))["project"]["version"]
    if not sdk == match_one("sdk/python/lampos_sdk/__init__.py", r'^__version__ = "([^"]+)"$'):
        raise ValueError("Python SDK version mismatch")
    clients = {"python": sdk, "typescript": package_version("sdk/typescript")}
    specs = {p.stem: yaml.safe_load(p.read_text(encoding="utf-8"))["info"]["version"]
             for p in sorted((ROOT / "api/openapi/v1").glob("*.yaml"))}
    if not {"agent-api", "gateway", "bff"} <= specs.keys() or not all(
            re.fullmatch(STABLE, v) for v in [*clients.values(), *specs.values()]):
        raise ValueError("Expected an independent X.Y.Z version for each SDK and OpenAPI document")
    schema = int(match_one("pkg/lifecycle/schema.go", r"^const PostgreSQLVersion = (\d+)$"))
    migrations = sorted((ROOT / "deploy/postgres/migrations").glob("*.up.sql"))
    if [p.name[:4] for p in migrations] != [f"{i:04d}" for i in range(1, schema + 1)]:
        raise ValueError("Expected a continuous migration history through the binary schema version")
    notes = ROOT / f"docs/releases/v{version}.md"
    if not notes.is_file() or not notes.read_text(encoding="utf-8").startswith(f"# LampOS v{version}\n"):
        raise ValueError(f"Missing release notes for v{version}")
    return {"version": version, "channel": release_channel, "postgres_schema": schema,
            "sdk_source_versions": clients, "openapi_versions": specs}


def assets(version):
    return {"release.json", "order-demo.html", f"lampos-{version}.tgz", "lampos-windows-amd64.zip",
            *(oci.filename(name) for name in IMAGES),
            *(f"lampos-{system}-{arch}.tar.gz" for system in ("linux", "darwin") for arch in ("amd64", "arm64"))}


def require_files(directory, expected):
    paths = list(directory.iterdir())
    if {p.name for p in paths} != expected or any(
            p.is_symlink() or not p.is_file() or not p.stat().st_size for p in paths):
        raise ValueError(f"Expected exactly {sorted(expected)} in {directory}")


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def bundle(dist, tag, commit, receipts=None, *, export_images=False):
    """Seal the build outputs once, or recheck the entire bundle before publication."""
    expected = manifest(tag)
    if not re.fullmatch("[0-9a-f]{40}", commit):
        raise ValueError("Expected a Git commit")
    expected["commit"] = commit
    names = assets(expected["version"])
    sealing = receipts is not None
    initial = names if sealing else names | {CHECKSUMS}
    if sealing and export_images:
        initial = names - {oci.filename(name) for name in IMAGES}
    require_files(dist, initial)
    path = dist / "release.json"
    data = json.loads(path.read_text(encoding="utf-8"))
    if sealing:
        if data != expected:
            raise ValueError("Release metadata does not match this commit")
        require_files(receipts, IMAGES)
        data["images"] = {name: (receipts / name).read_text(encoding="ascii").strip() for name in IMAGES}
    images = data["images"]
    if set(images) != IMAGES or not all(oci.DIGEST.fullmatch(value) for value in images.values()):
        raise ValueError("Release metadata or image digests do not match this build")
    if sealing and export_images:
        oci.export(dist, images, expected["version"])
        require_files(dist, names)
    hashes = {name: digest(dist / name) for name in sorted(names - {"release.json"})}
    archives = {}
    for name, index in images.items():
        file = oci.filename(name)
        oci.verify(dist / file, name, index, expected["version"], commit)
        archives[name] = {"file": file, "sha256": hashes[file]}
    if sealing:
        data["image_archives"] = archives
        path.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n", encoding="utf-8", newline="\n")
    elif data != {**expected, "images": images, "image_archives": archives}:
        raise ValueError("Release metadata or image archives do not match this build")
    hashes["release.json"] = digest(path)
    checks = "".join(f"{hashes[name]}  {name}\n" for name in sorted(names)).encode("ascii")
    if sealing:
        (dist / CHECKSUMS).write_bytes(checks)
    elif (dist / CHECKSUMS).read_bytes() != checks:
        raise ValueError("Release checksum mismatch")
    hashes[CHECKSUMS] = hashlib.sha256(checks).hexdigest()
    return data, hashes


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("check", "metadata", "assemble"))
    parser.add_argument("--tag", help="Require the source release to match this Git tag")
    parser.add_argument("--export-images", action="store_true", help="Download the staged indexes by digest during assembly")
    args = parser.parse_args()
    if args.command == "assemble":
        bundle(Path("release-dist"), args.tag, os.environ["GITHUB_SHA"], Path("release-images"),
               export_images=args.export_images)
        return
    data = manifest(args.tag)
    if args.command == "metadata":
        sha = os.environ["GITHUB_SHA"]
        if not re.fullmatch("[0-9a-f]{40}", sha):
            raise ValueError("Expected a Git commit")
        data["commit"] = sha
        with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as output:
            for key in ("version", "channel", "commit"):
                print(f"{key}={data[key]}", file=output)
    print(json.dumps(data, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
