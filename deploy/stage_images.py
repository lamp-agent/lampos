"""Prepare offline Buildx archives and stage only their immutable registry digests."""
import argparse
import hashlib
import os
from pathlib import Path
import re
import subprocess
import time

import release_oci as oci


# ORAS reports these two registry error codes with spaces in its diagnostics.
# Match the code, never an arbitrary substring of a denial or local error.
BLOB_UNKNOWN = re.compile(
    rb'Error (?:from destination registry for "[^"\r\n]+"|response from registry): '
    rb'(?:manifest[ _])?blob[ _]unknown(?:: [^\r\n]*| to registry)?', re.IGNORECASE)


def prepare(layout, directory, name, digest, version, commit):
    directory.mkdir(exist_ok=True)
    archive = directory / oci.filename(name)
    oci.pack(layout, archive, digest, version)
    oci.verify(archive, name, digest, version, commit)


def checksum(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").digest()


def upload(path, name, digest):
    # Neither end has a tag. --force traverses missing children even if an
    # earlier attempt already installed the parent manifest.
    target = f"{oci.REGISTRY}/{name}@{digest}"
    args = ["oras", "cp", "--force", "--concurrency", "3", "--from-oci-layout", f"{path}@{digest}", target]
    original = checksum(path)
    for attempt, delay in enumerate((0, 5, 15), 1):
        if delay:
            print(f"Registry reported a missing blob for {name}. Retrying in {delay}s.", flush=True)
            time.sleep(delay)
            if checksum(path) != original:
                raise ValueError(f"Archive changed between attempts for {name}")
        result = subprocess.run(args, capture_output=True, timeout=300)
        if result.returncode == 0:
            break
        if not BLOB_UNKNOWN.fullmatch(result.stderr.strip()):
            raise RuntimeError(f"Registry rejected {name} on attempt {attempt} (ORAS exit {result.returncode})")
    else:
        raise RuntimeError(f"Registry still missing blobs for {name} after {attempt} attempts")

    # A digest supplied in the reference is not evidence of a successful
    # transfer. Fetch the actual bytes instead of echoing the requested ID.
    result = subprocess.run(["oras", "manifest", "fetch", "--output", "-", target],
                            capture_output=True, timeout=45)
    if result.returncode or "sha256:" + hashlib.sha256(result.stdout).hexdigest() != digest:
        raise ValueError(f"Remote OCI index verification failed for {name}")


def stage(directory, receipts, version, commit):
    expected = {oci.filename(name) for name in oci.IMAGES}
    if (receipts.exists() or {p.name for p in directory.iterdir()} != expected or
            any(p.is_symlink() or not p.is_file() for p in directory.iterdir())):
        raise ValueError("Expected the complete set of local OCI archives and a fresh receipt directory")
    # Validate all five archives against this checkout before the first write.
    images = {name: oci.verify(directory / oci.filename(name), name, None, version, commit)
              for name in sorted(oci.IMAGES)}
    for name, digest in images.items():
        print(f"Staging {name}@{digest}", flush=True)
        upload(directory / oci.filename(name), name, digest)
    receipts.mkdir()
    for name, digest in images.items():
        (receipts / name).write_text(digest + "\n", encoding="ascii", newline="\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--commit", required=True)
    parser.add_argument("--version", required=True)
    actions = parser.add_subparsers(dest="command", required=True)
    pack = actions.add_parser("pack")
    pack.add_argument("--image", required=True, choices=sorted(oci.IMAGES))
    pack.add_argument("--layout", required=True, type=Path)
    pack.add_argument("--digest", required=True)
    actions.add_parser("stage")
    args = parser.parse_args()
    if not re.fullmatch("[0-9a-f]{40}", args.commit):
        raise SystemExit("Expected a Git commit")
    directory = Path("release-oci")
    if args.command == "pack":
        prepare(args.layout, directory, args.image, args.digest, args.version, args.commit)
        return
    if (os.environ.get("GITHUB_REPOSITORY", "").lower() != oci.REPO or
            os.environ.get("GITHUB_EVENT_NAME") != "push" or
            os.environ.get("GITHUB_REF") != f"refs/tags/v{args.version}"):
        raise SystemExit("Staging requires a LampOS release tag push")
    stage(directory, Path("release-images"), args.version, args.commit)


if __name__ == "__main__":
    main()
