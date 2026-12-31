"""Promote one verified tag from the release workflow's serialized publish job."""
import json
import os
from pathlib import Path
import re
import subprocess

import release
from release_oci import DIGEST, REGISTRY, REPO


def run(*args):
    return subprocess.check_output(args, text=True).strip()


def pages(endpoint):
    # A failed request, including a 404 or a failed later page, is never an empty inventory.
    result = json.loads(run("gh", "api", "--paginate", "--slurp", endpoint + "?per_page=100"))
    if not result or not all(isinstance(page, list) for page in result):
        raise ValueError("Incomplete GitHub inventory")
    return [row for page in result for row in page]


def verify_ref(tag, commit):
    ref = f"refs/tags/{tag}"
    peeled = ref + "^{}"
    refs = run("git", "ls-remote", "--tags", "origin", ref, peeled)
    targets = {name: sha for sha, name in (line.split() for line in refs.splitlines())}
    if ref not in targets or targets.get(peeled, targets[ref]) != commit:
        raise ValueError("Remote tag is missing or points at a different commit")


def inspect_index(ref, digest):
    index = json.loads(run("docker", "buildx", "imagetools", "inspect", ref, "--format", "{{json .Manifest}}"))
    arches = [entry["platform"]["architecture"] for entry in index["manifests"]
              if entry["platform"]["os"] == "linux"]
    if index["digest"] != digest or sorted(arches) != ["amd64", "arm64"]:
        raise ValueError(f"Unexpected manifest for {ref}")


def inventory(images, verify_indexes):
    # ORAS uses the same Docker login as Buildx. A failed or malformed
    # registry listing must never be interpreted as a missing tag.
    tags = {}
    for name, digest in images.items():
        if verify_indexes:
            inspect_index(f"{REGISTRY}/{name}@{digest}", digest)
        listed = json.loads(run("oras", "repo", "tags", "--format", "json", f"{REGISTRY}/{name}")).get("tags")
        if (not isinstance(listed, list) or not all(isinstance(tag, str) and tag for tag in listed)
                or len(set(listed)) != len(listed)):
            raise ValueError(f"Incomplete tag inventory for {name}")
        tags[name] = dict.fromkeys(listed)
    return tags


def resolve(name, tags, label):
    if label in tags and tags[label] is None:
        value = run("oras", "resolve", f"{REGISTRY}/{name}:{label}")
        if not DIGEST.fullmatch(value):
            raise ValueError(f"Invalid digest for {name}:{label}")
        tags[label] = value
    return tags.get(label)


def aliases(version, releases, tags):
    if "-" in version:
        return []
    published = {r["tag_name"].removeprefix("v") for r in releases if not r["draft"] and not r["prerelease"]}
    known = published.union(*(set(row) for row in tags.values()))
    versions = {v: tuple(map(int, v.split("."))) for v in known if re.fullmatch(release.STABLE, v)}
    current = tuple(map(int, version.split(".")))
    result = []
    for alias in (version.rsplit(".", 1)[0], "latest"):
        series = {v: n for v, n in versions.items() if alias == "latest" or v.startswith(alias + ".")}
        if any(n > current for n in series.values()):
            continue
        for name, existing in tags.items():
            if alias not in existing:
                continue
            digest = resolve(name, existing, alias)
            if not any(resolve(name, existing, v) == digest for v in sorted(series, key=series.get, reverse=True)):
                raise ValueError(f"Cannot establish current version of {name}:{alias}")
        result.append(alias)
    return result


def promote(images, tags, labels):
    for name, digest in images.items():
        missing = [label for label in labels if tags[name].get(label) != digest]
        if missing:
            image = f"{REGISTRY}/{name}"
            args = [arg for label in missing for arg in ("--tag", f"{image}:{label}")]
            run("docker", "buildx", "imagetools", "create", *args, f"{image}@{digest}")
            for label in missing:
                inspect_index(f"{image}:{label}", digest)


def find_release(releases, tag, commit):
    title = f"LampOS {tag}"
    matches = [r for r in releases if r["tag_name"] == tag or r.get("name") == title]
    if len(matches) > 1:
        raise ValueError(f"Duplicate releases for {tag}")
    if not matches:
        return None
    row = matches[0]
    # GitHub can return a branch here for a pre-existing tag. Verify the peeled ref separately.
    target = row["target_commitish"]
    if (row["tag_name"] != tag or row["name"] != title or
            (re.fullmatch("[0-9a-f]{40}", target) and target != commit)):
        raise ValueError(f"Release title, tag or commit conflict for {tag}")
    return row


def missing_assets(row, marker, preview, dist, hashes):
    if row is None:
        return sorted(hashes)
    if row["prerelease"] != preview or marker not in (row["body"] or ""):
        raise ValueError("This tag already has a different release")
    missing = set(hashes)
    for asset in row["assets"]:
        name = asset["name"]
        if (name not in missing or asset["state"] != "uploaded" or
                asset.get("digest") != "sha256:" + hashes[name] or asset["size"] != (dist / name).stat().st_size):
            raise ValueError(f"Existing release asset conflicts with the build: {name}")
        missing.remove(name)
    if missing and not row["draft"]:
        raise ValueError("Published release is missing assets")
    return sorted(missing)


def image_plan(data, releases, verify_indexes):
    tags = inventory(data["images"], verify_indexes)
    fixed = [data["version"], "sha-" + data["commit"][:7]]
    for name, digest in data["images"].items():
        for label in fixed:
            if resolve(name, tags[name], label) not in (None, digest):
                raise ValueError(f"Immutable image tag already exists with different bytes: {name}:{label}")
    return tags, fixed, aliases(data["version"], releases, tags)


def publish(dist, tag, commit):
    data, hashes = release.bundle(dist, tag, commit)
    preview = data["channel"] == "preview"
    marker = f"<!-- LampOS {commit} {hashes[release.CHECKSUMS]} -->"
    endpoint = f"repos/{REPO}/releases"
    verify_ref(tag, commit)
    releases = pages(endpoint)
    ready = find_release(releases, tag, commit)
    missing = missing_assets(ready, marker, preview, dist, hashes)
    tags, fixed, moving = image_plan(data, releases, verify_indexes=True)

    # The marker also binds an empty draft to its precise build after a lost create response.
    if ready is None:
        notes = release.read(f"docs/releases/{tag}.md").rstrip() + "\n\n" + marker
        run("gh", "release", "create", tag, "--repo", REPO, "--verify-tag", "--draft",
            "--target", commit, "--title", f"LampOS {tag}", "--notes", notes,
            *(["--prerelease"] if preview else []))
    if missing:
        run("gh", "release", "upload", tag, "--repo", REPO, *(str(dist / name) for name in missing))
        releases = pages(endpoint)
        ready = find_release(releases, tag, commit)
        if missing_assets(ready, marker, preview, dist, hashes):
            raise ValueError("Release upload incomplete")
        # Recheck mutable names after the potentially long binary transfer.
        tags, fixed, moving = image_plan(data, releases, verify_indexes=False)

    verify_ref(tag, commit)
    promote(data["images"], tags, fixed)
    if ready["draft"]:
        verify_ref(tag, commit)
        latest = "--latest=true" if "latest" in moving else "--latest=false"
        run("gh", "release", "edit", tag, "--repo", REPO, "--draft=false", latest)
        published = find_release(pages(endpoint), tag, commit)
        if missing_assets(published, marker, preview, dist, hashes) or published["draft"]:
            raise ValueError("Release not published")
    promote(data["images"], tags, moving)


if __name__ == "__main__":
    if (os.environ.get("GITHUB_REPOSITORY", "").lower() != REPO or
            os.environ.get("GITHUB_EVENT_NAME") != "push" or
            not os.environ.get("GITHUB_REF", "").startswith("refs/tags/v")):
        raise SystemExit("Expected a LampOS release tag")
    publish(Path("release-dist"), os.environ["GITHUB_REF_NAME"], run("git", "rev-parse", "HEAD"))
