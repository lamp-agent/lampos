"""Require successful push CI on the exact release commit before writing packages."""
import argparse
from dataclasses import dataclass
import http.client
import json
import os
import re
import sys
import time
from urllib.parse import quote, urlencode


# All required jobs must pass on the same commit. The recovery rehearsal runs
# on main only, before tagging. Resolve workflow IDs in the caller's repo.
REQUIRED = {
    ".github/workflows/ci.yml": {"sdk", "delivery", "web", "go", "postgres-persistence"},
    ".github/workflows/resilience-native.yml": {
        "Resilience race tests on windows-latest", "Resilience race tests on macos-latest"},
    ".github/workflows/service-smoke.yml": {"computer acceptance", "distributed acceptance"},
}
MAIN_ONLY = {".github/workflows/ci.yml": {"recovery"}}
PENDING = {"requested", "queued", "waiting", "pending", "in_progress"}


class CheckError(Exception):
    pass


class Pending(Exception):
    pass


def require(condition, reason):
    if not condition:
        raise CheckError(reason)


def positive(value):
    require(type(value) is int and value > 0, "Invalid GitHub ID or attempt number")
    return value


@dataclass(frozen=True)
class Target:
    repository: str
    repository_id: int
    sha: str
    refs: tuple[str, ...]

    @classmethod
    def from_env(cls, env):
        repo = env["GITHUB_REPOSITORY"]
        sha = env["RELEASE_COMMIT"]
        event = env["GITHUB_EVENT_NAME"]
        ref = env["GITHUB_REF"]
        require(env["GITHUB_ACTIONS"] == "true" and env["GITHUB_API_URL"] == "https://api.github.com",
                "Expected a GitHub Actions run on github.com")
        require(re.fullmatch(r"[A-Za-z0-9-]+/[\w.-]+", repo, re.ASCII)
                and repo.split("/")[-1] not in (".", ".."), "Invalid repository")
        require(re.fullmatch("[0-9a-f]{40}", sha) and sha == env["GITHUB_SHA"],
                "Release metadata and triggering commit differ")
        if event == "workflow_dispatch" and ref == "refs/heads/main":
            refs = ("main",)
        else:
            require(event in ("push", "workflow_dispatch") and re.fullmatch(r"refs/tags/v[0-9][a-z0-9.-]{0,119}", ref),
                    "Expected a release tag or a manual rehearsal on main")
            refs = ("main", ref.removeprefix("refs/tags/"))
        return cls(repo, positive(int(env["GITHUB_REPOSITORY_ID"])), sha, refs)

    def owns(self, repo):
        return repo["full_name"] == self.repository and positive(repo["id"]) == self.repository_id


def github(target, token):
    # One fixed public API host. Never fall back to local gh/git credentials,
    # follow redirects, or include response bodies or authorization in errors.
    require(token, "Missing workflow token")

    def get(path, **params):
        resource = f"/repos/{target.repository}/{path}"
        if params:
            resource += "?" + urlencode(params)
        conn = http.client.HTTPSConnection("api.github.com", timeout=20)
        try:
            conn.request("GET", resource, headers={
                "User-Agent": "LampOS-release-checks", "Accept": "application/vnd.github+json",
                "Cache-Control": "no-cache",
                "X-GitHub-Api-Version": "2026-03-10", "Authorization": "Bearer " + token,
            })
            response = conn.getresponse()
            require(response.status == 200, f"GitHub returned HTTP {response.status} for {path}")
            return json.load(response)
        finally:
            conn.close()

    return get


def inventory(get, path, key, **params):
    """Do not accept a partial run list, including GitHub's filtered search cap."""
    rows = []
    count = None
    for page in range(1, 11):
        result = get(path, page=page, per_page=100, **params)
        if count is None:
            count = result["total_count"]
        require(type(count) is int and 0 <= count < 1000 and count == result["total_count"],
                f"Incomplete or changing {key} inventory")
        batch = result[key]
        require(isinstance(batch, list) and len(batch) == min(100, count - len(rows)),
                f"Unexpected {key} page size")
        rows.extend(batch)
        if len(rows) == count:
            require(len({positive(r["id"]) for r in rows}) == count, f"Duplicate {key} record")
            return rows
    raise CheckError(f"Too many {key} records")


def workflows(get):
    ids = {}
    for path in REQUIRED:
        workflow = get("actions/workflows/" + path.rsplit("/", 1)[1])
        require(workflow["path"] == path and workflow["state"] == "active", f"Missing active {path}")
        ids[path] = positive(workflow["id"])
    require(len(set(ids.values())) == len(ids), "Ambiguous workflow IDs")
    return ids


def latest_runs(get, target, ids):
    # head_branch is a short name for BOTH tag and branch pushes. Check the
    # actual release ref and reject namespace collisions separately below.
    latest = {}
    seen = set()
    for row in inventory(get, "actions/runs", "workflow_runs", event="push", head_sha=target.sha):
        ref, path = row["head_branch"], row["path"]
        if ref not in target.refs or (path not in ids and row["workflow_id"] not in ids.values()):
            continue
        require(path in ids and positive(row["workflow_id"]) == ids[path] and row["event"] == "push"
                and row["head_sha"] == target.sha and target.owns(row["repository"])
                and target.owns(row["head_repository"]), f"Unexpected workflow identity or source for {ref}")
        number = positive(row["run_number"])
        require((path, number) not in seen, f"Ambiguous run number for {path}")
        seen.add((path, number))
        key = ref, path
        if key not in latest or number > latest[key]["run_number"]:
            latest[key] = row

    ready = {}
    waiting = []
    for ref in target.refs:
        for path in REQUIRED:
            row = latest.get((ref, path))
            label = f"{ref} {path}"
            if row is None:
                waiting.append(label + " missing")
                continue
            attempt = positive(row["run_attempt"])
            status = row["status"]
            label += f" run {row['id']} attempt {attempt}"
            if status in PENDING and row["conclusion"] is None:
                waiting.append(label + " " + status)
                continue
            require(status == "completed" and row["conclusion"] == "success",
                    label + f" did not succeed ({row['conclusion']})")
            ready[ref, path] = row["id"], attempt
    if waiting:
        raise Pending(", ".join(waiting))
    return ready


def verify_jobs(get, target, ref, path, run_id, attempt):
    # Select the last execution of each job. Re-running only failed jobs keeps
    # successful siblings from earlier attempts, including their outputs.
    latest = {}
    seen = set()
    required = REQUIRED[path]
    if ref == "main":
        required = required | MAIN_ONLY.get(path, set())
    rows = inventory(get, f"actions/runs/{run_id}/jobs", "jobs", filter="all")
    for job in rows:
        number = positive(job["run_attempt"])
        name = job["name"]
        require(positive(job["run_id"]) == run_id and job["head_sha"] == target.sha and job["head_branch"] == ref
                and number <= attempt, f"Unexpected job or newer attempt in run {run_id}")
        if name not in required:
            continue
        require((name, number) not in seen, f"Ambiguous job {name} in run {run_id}")
        seen.add((name, number))
        if name not in latest or number > latest[name]["run_attempt"]:
            latest[name] = job
    require(any(job["run_attempt"] == attempt for job in rows), f"Missing attempt {attempt} in run {run_id}")
    for name in sorted(required):
        job = latest.get(name)
        require(job and job["status"] == "completed" and job["conclusion"] == "success",
                f"{ref} {path} run {run_id} requires successful job {name}")


def verify_refs(get, target):
    for ref in target.refs:
        other = ("tags/" if ref == "main" else "heads/") + ref
        matches = get("git/matching-refs/" + other)
        require(isinstance(matches, list) and not any(r["ref"] == "refs/" + other for r in matches),
                f"Ambiguous branch and tag named {ref}")
        if ref != "main":
            # Resolve annotated and lightweight tags to their commit.
            tag = quote("refs/tags/" + ref, safe="")
            require(get("commits/" + tag)["sha"] == target.sha, "Release tag moved")


def verify(target, get, *, wait=False, monotonic=time.monotonic, sleep=time.sleep):
    deadline = monotonic() + (70 * 60 if wait else 4 * 60)
    ids = workflows(get)
    previous = None
    while True:
        try:
            runs = latest_runs(get, target, ids)
            for (ref, path), (run_id, attempt) in runs.items():
                verify_jobs(get, target, ref, path, run_id, attempt)
            verify_refs(get, target)
            # A newer push or rerun may have started while we inspected jobs.
            if latest_runs(get, target, ids) != runs:
                raise Pending("Workflow attempts changed during verification")
            require(monotonic() < deadline, "Release check timed out")
            for (ref, path), (run_id, attempt) in runs.items():
                print(f"Verified {ref} {path} at {target.sha} "
                      f"https://github.com/{target.repository}/actions/runs/{run_id}/attempts/{attempt}")
            return
        except Pending as exc:
            reason = str(exc)
            require(wait, reason)
            remaining = deadline - monotonic()
            require(remaining > 0, "Timed out waiting for " + reason)
            if previous != reason:
                print("Waiting for " + reason, flush=True)
                previous = reason
            sleep(min(30, remaining))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wait", action="store_true", help="Wait up to 70 minutes for missing or pending runs")
    args = parser.parse_args()
    try:
        target = Target.from_env(os.environ)
        verify(target, github(target, os.environ["GH_TOKEN"]), wait=args.wait)
    except CheckError as error:
        print("Release blocked. " + str(error), file=sys.stderr)
    except (KeyError, TypeError, ValueError, OSError, http.client.HTTPException):
        print("Release blocked. Incomplete Actions environment or GitHub API response.", file=sys.stderr)
    else:
        return 0
    print("Resolve the required push checks, then re-run the failed jobs in LampOS Release.", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
