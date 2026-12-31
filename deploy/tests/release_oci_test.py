"""Exercise offline release archives with two Linux platforms and a BuildKit attestation."""
import gzip
import hashlib
import io
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile
import unittest
from unittest.mock import patch

DEPLOY = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(DEPLOY))
import release_oci as oci


def image(layout, name, version, commit, arches=("amd64", "arm64"), proof_mode="valid"):
    blobs = layout / oci.BLOBS
    blobs.mkdir(parents=True)

    def put(media, data):
        raw = data if isinstance(data, bytes) else json.dumps(data).encode()
        key = hashlib.sha256(raw).hexdigest()
        (blobs / key).write_bytes(raw)
        return {"mediaType": media, "digest": "sha256:" + key, "size": len(raw)}

    def manifest(config, layer, arch):
        desc = put(oci.MANIFEST, {"schemaVersion": 2, "mediaType": oci.MANIFEST,
                                 "config": put("application/vnd.oci.image.config.v1+json", config),
                                 "layers": [layer]})
        desc["platform"] = {"os": config["os"], "architecture": arch}
        return desc

    manifests = []
    for arch in arches:
        payload = f"{name} {arch}\n".encode()
        layer = io.BytesIO()
        with tarfile.open(fileobj=layer, mode="w") as tar:
            entry = tarfile.TarInfo("platform.txt")
            entry.size = len(payload)
            tar.addfile(entry, io.BytesIO(payload))
        labels = {"org.opencontainers.image." + key: value for key, value in {
            "source": "https://github.com/lamp-agent/lampos", "version": version, "revision": commit,
            "title": name}.items()}
        config = {"architecture": arch, "os": "linux", "config": {"Labels": labels},
                  "rootfs": {"type": "layers", "diff_ids": ["sha256:" + hashlib.sha256(layer.getvalue()).hexdigest()]}}
        compressed = put("application/vnd.oci.image.layer.v1.tar+gzip", gzip.compress(layer.getvalue(), mtime=0))
        manifests.append(manifest(config, compressed, arch))
    proofs = []
    for platform in manifests:
        if proof_mode == "missing" and proofs:
            break
        digest = platform["digest"]
        subject = "0" * 64 if proof_mode == "wrong" else digest[7:]
        statement = {"_type": "https://in-toto.io/Statement/v0.1", "predicateType": "https://slsa.dev/provenance/v0.2",
                     "subject": [{"digest": {"sha256": subject}}]}
        proof = manifest({"os": "unknown", "architecture": "unknown"},
                         put("application/vnd.in-toto+json", statement), "unknown")
        proof["annotations"] = {"vnd.docker.reference.type": "attestation-manifest",
                                "vnd.docker.reference.digest": digest}
        proofs.append(proof)
    root = put(oci.INDEX, {"schemaVersion": 2, "mediaType": oci.INDEX, "manifests": manifests + proofs})
    (layout / "oci-layout").write_bytes(oci.LAYOUT)
    (layout / "index.json").write_bytes(oci.entrypoint(root["digest"], root["size"], version))
    return root["digest"]


class ArchiveTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.layout = self.root / "image"
        self.archive = self.root / "lampos.oci.tar"
        self.version, self.commit = "1.5.0", "a" * 40
        self.digest = image(self.layout, "lampos", self.version, self.commit)

    def verify(self, archive, digest):
        oci.verify(archive, "lampos", digest, self.version, self.commit)

    def test_archive_repack_reproduces_original_bytes(self):
        oci.pack(self.layout, self.archive, self.digest, self.version)
        self.verify(self.archive, self.digest)
        copy = self.root / "copy.tar"
        for blob in (self.layout / oci.BLOBS).iterdir():
            blob.touch()
        oci.pack(self.layout, copy, self.digest, self.version)
        self.assertEqual(self.archive.read_bytes(), copy.read_bytes())
        with self.assertRaises(FileExistsError):
            oci.pack(self.layout, copy, self.digest, self.version)

    def test_rejects_unrelated_or_single_platform_image(self):
        for name, arches in (("lampos-app", ("amd64", "arm64")), ("lampos", ("amd64",))):
            directory = self.root / name
            archive = self.root / (name + ".tar")
            digest = image(directory, name, self.version, self.commit, arches)
            oci.pack(directory, archive, digest, self.version)
            with self.assertRaises(ValueError):
                self.verify(archive, digest)

    def test_rejects_partial_or_unrelated_build_provenance(self):
        for mode in ("missing", "wrong"):
            layout, archive = self.root / mode, self.root / (mode + ".tar")
            digest = image(layout, "lampos", self.version, self.commit, proof_mode=mode)
            oci.pack(layout, archive, digest, self.version)
            with self.assertRaisesRegex(ValueError, "provenance|subject"):
                self.verify(archive, digest)

    def test_rejects_layout_claiming_a_different_buildx_digest(self):
        path = self.layout / "index.json"
        index = json.loads(path.read_bytes())
        index["manifests"][0]["digest"] = "sha256:" + "0" * 64
        path.write_text(json.dumps(index))
        with self.assertRaisesRegex(ValueError, "reported index"):
            oci.pack(self.layout, self.archive, self.digest, self.version)
        self.assertFalse(self.archive.exists())

    def test_rejects_unreferenced_blobs_and_wrong_commit(self):
        oci.pack(self.layout, self.archive, self.digest, self.version)
        with self.assertRaisesRegex(ValueError, "labels"):
            oci.verify(self.archive, "lampos", self.digest, self.version, "b" * 40)
        with tarfile.open(self.archive, "a") as archive:
            archive.addfile(tarfile.TarInfo(oci.BLOBS + "f" * 64))
        with self.assertRaisesRegex(ValueError, "referenced"):
            self.verify(self.archive, self.digest)

    def test_rejects_corrupt_proof_and_duplicate_entry(self):
        root = json.loads((self.layout / oci.blob(self.digest)).read_bytes())
        proof = json.loads((self.layout / oci.blob(root["manifests"][-1]["digest"])).read_bytes())
        path = self.layout / oci.blob(proof["layers"][0]["digest"])
        path.write_bytes(b"!" * path.stat().st_size)
        oci.pack(self.layout, self.archive, self.digest, self.version)
        with self.assertRaisesRegex(ValueError, "digest"):
            self.verify(self.archive, self.digest)
        with tarfile.open(self.archive, "a") as archive:
            archive.addfile(tarfile.TarInfo("index.json"))
        with self.assertRaisesRegex(ValueError, "Duplicate"):
            self.verify(self.archive, self.digest)

    @unittest.skipUnless(shutil.which("oras"), "ORAS is installed in delivery CI")
    def test_oras_round_trip_both_platforms(self):
        # Keep the registry offline. Exercise the exact ORAS copy and packing
        # commands with a local layout as the source, then restore from tar.
        original = subprocess.run

        def local(args, **options):
            self.assertEqual(args[:4], ["oras", "cp", "--to-oci-layout", f"ghcr.io/lamp-agent/lampos@{self.digest}"])
            return original([*args[:3], "--from-oci-layout", f"{self.layout}@{self.digest}", args[4]], **options)

        with patch.object(oci.subprocess, "run", side_effect=local):
            oci.export(self.root, {"lampos": self.digest}, self.version)
        self.verify(self.archive, self.digest)
        ref = f"{self.archive}:{self.version}"
        self.assertEqual(subprocess.check_output(["oras", "resolve", "--oci-layout", ref], text=True).strip(), self.digest)
        restored = self.root / "restored"
        subprocess.run(["oras", "cp", "--from-oci-layout", "--to-oci-layout", ref,
                        f"{restored}:{self.version}"], check=True)
        archive = self.root / "restored.tar"
        oci.pack(restored, archive, self.digest, self.version)
        self.verify(archive, self.digest)
        self.assertEqual(self.archive.read_bytes(), archive.read_bytes())
        tags = subprocess.check_output(["oras", "repo", "tags", "--format", "json", "--oci-layout", str(archive)])
        self.assertEqual(json.loads(tags)["tags"], [self.version])


if __name__ == "__main__":
    unittest.main()
