"""Move a staged GHCR index, its platform images and its attestations as one OCI archive."""
import hashlib
import io
import json
from pathlib import Path
import re
import subprocess
import tarfile
import tempfile


REGISTRY = "ghcr.io/lamp-agent"
REPO = "lamp-agent/lampos"
IMAGES = {"lampos", "lampos-app", "lampos-evolved", "lampos-scheduler", "lampos-web"}
INDEX = "application/vnd.oci.image.index.v1+json"
MANIFEST = "application/vnd.oci.image.manifest.v1+json"
BLOBS = "blobs/sha256/"
DIGEST = re.compile(r"sha256:[0-9a-f]{64}")
LAYOUT = b'{"imageLayoutVersion":"1.0.0"}'


def filename(name):
    return name + ".oci.tar"


def blob(digest):
    if not DIGEST.fullmatch(digest):
        raise ValueError("Expected a sha256 image digest")
    return BLOBS + digest[7:]


def entrypoint(digest, size, version):
    # The transport has a single named reference. Keep the actual image
    # index as an unchanged blob, including all BuildKit attestations.
    root = {"mediaType": INDEX, "digest": digest, "size": size,
            "annotations": {"org.opencontainers.image.ref.name": version}}
    return json.dumps({"schemaVersion": 2, "manifests": [root]}, separators=(",", ":")).encode()


def pack(layout, target, digest, version):
    """Normalize only the tar headers and layout entry point for byte-identical retries."""
    size = (layout / blob(digest)).stat().st_size
    source = json.loads((layout / "index.json").read_bytes())
    # Buildx includes annotations on the root. ORAS may also list each
    # platform and attestation separately alongside the same root.
    roots = [d for d in source["manifests"] if d["mediaType"] == INDEX]
    if (json.loads((layout / "oci-layout").read_bytes()) != json.loads(LAYOUT) or
            source["schemaVersion"] != 2 or len(roots) != 1 or
            roots[0]["digest"] != digest or roots[0]["size"] != size):
        raise ValueError("OCI layout does not match the reported index")
    index = entrypoint(digest, size, version)
    with tarfile.open(target, "x:", format=tarfile.USTAR_FORMAT) as archive:
        for name, raw in (("oci-layout", LAYOUT), ("index.json", index)):
            info = tarfile.TarInfo(name)
            info.size = len(raw)
            archive.addfile(info, io.BytesIO(raw))
        for path in sorted((layout / BLOBS).iterdir()):
            if path.is_symlink() or not path.is_file() or not re.fullmatch("[0-9a-f]{64}", path.name):
                raise ValueError("Unexpected OCI blob path")
            info = tarfile.TarInfo(BLOBS + path.name)
            info.size = path.stat().st_size
            with path.open("rb") as stream:
                archive.addfile(info, stream)


def export(dist, images, version):
    for name, digest in sorted(images.items()):
        with tempfile.TemporaryDirectory() as directory:
            layout = Path(directory) / "image"
            subprocess.run(["oras", "cp", "--to-oci-layout", f"{REGISTRY}/{name}@{digest}",
                            f"{layout}:{version}"], check=True)
            pack(layout, dist / filename(name), digest, version)


def verify(path, name, digest, version, commit):
    """Verify every descriptor without extracting image layers or trusting tar paths."""
    if path.stat().st_size >= 2 ** 31:
        raise ValueError(f"{name} exceeds the GitHub Release asset size limit")
    with tarfile.open(path, "r:") as archive:
        entries = {entry.name: entry for entry in archive}
        if len(entries) != len(archive.members) or not all(entry.isfile() for entry in entries.values()):
            raise ValueError("Duplicate or non-file OCI archive entry")
        seen = {"oci-layout", "index.json"}

        def read(member, metadata=True):
            if member not in entries:
                raise ValueError(f"Missing OCI member {member}")
            with archive.extractfile(entries[member]) as stream:
                if not metadata:
                    return hashlib.file_digest(stream, "sha256").hexdigest()
                if entries[member].size > 8 << 20:
                    raise ValueError("Oversized OCI metadata")
                return stream.read()

        def check(desc, metadata=True):
            key = blob(desc["digest"])
            if key not in entries or entries[key].size != desc["size"]:
                raise ValueError(f"Missing or truncated OCI blob {key}")
            if not metadata and key in seen:
                return
            seen.add(key)
            content = read(key, metadata)
            actual = hashlib.sha256(content).hexdigest() if metadata else content
            if key != BLOBS + actual:
                raise ValueError(f"OCI digest mismatch for {key}")
            if metadata:
                return json.loads(content)

        transport = read("index.json")
        if digest is None:
            digest = json.loads(transport)["manifests"][0]["digest"]
        root = blob(digest)
        if (root not in entries or read("oci-layout") != LAYOUT or
                transport != entrypoint(digest, entries[root].size, version)):
            raise ValueError("OCI archive does not reference the staged index")
        index = check({"digest": digest, "size": entries[root].size})
        if index["schemaVersion"] != 2 or index["mediaType"] != INDEX:
            raise ValueError("Expected an OCI image index")
        platforms = []
        proven = set()
        image_sizes = {d["digest"]: d["size"] for d in index["manifests"] if d["platform"]["os"] == "linux"}
        for desc in index["manifests"]:
            manifest = check(desc)
            if desc["mediaType"] != MANIFEST or manifest["schemaVersion"] != 2:
                raise ValueError("Expected an OCI image manifest")
            config = check(manifest["config"])
            platform = desc["platform"]
            pair = platform["os"], platform["architecture"]
            if pair == ("unknown", "unknown") and desc.get("annotations", {}).get(
                    "vnd.docker.reference.type") == "attestation-manifest":
                reference = desc["annotations"].get("vnd.docker.reference.digest")
                subject = manifest.get("subject")
                if reference not in image_sizes or (subject is not None and
                        (subject["mediaType"] != MANIFEST or subject["digest"] != reference or
                         subject["size"] != image_sizes[reference])):
                    raise ValueError("OCI attestation does not refer to a packaged image")
                for layer in manifest["layers"]:
                    statement = check(layer)
                    if (layer["mediaType"] != "application/vnd.in-toto+json" or
                            statement.get("_type") not in ("https://in-toto.io/Statement/v0.1", "https://in-toto.io/Statement/v1") or
                            not statement.get("subject") or any(
                                s["digest"].get("sha256") != reference[7:] for s in statement["subject"])):
                        raise ValueError("Invalid OCI attestation subject")
                    if statement.get("predicateType") in ("https://slsa.dev/provenance/v0.2", "https://slsa.dev/provenance/v1"):
                        proven.add(reference)
                continue
            for layer in manifest["layers"]:
                check(layer, metadata=False)
            labels = config["config"]["Labels"]
            if (pair != (config["os"], config["architecture"]) or
                    labels.get("org.opencontainers.image.source") != "https://github.com/" + REPO or
                    labels.get("org.opencontainers.image.revision") != commit or
                    labels.get("org.opencontainers.image.version") != version or
                    labels.get("org.opencontainers.image.title") != name):
                raise ValueError("Unexpected OCI platform or build labels")
            platforms.append(pair)
        if sorted(platforms) != [("linux", "amd64"), ("linux", "arm64")] or seen != entries.keys():
            raise ValueError("Expected exactly the two Linux images and their referenced OCI blobs")
        if proven != image_sizes.keys():
            raise ValueError("Missing build provenance for a Linux platform")
        return digest
