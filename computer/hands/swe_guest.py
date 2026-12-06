"""Isolated evaluator entry point. The host passes data only on stdin."""
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path, PurePosixPath
from types import SimpleNamespace

def git(*args, data=None, check=True):
    return subprocess.run(["git", "-c", "safe.directory=/opt/lamp/swe-base", "-c", "core.hooksPath=/dev/null", "-c", "core.safecrlf=false", *args],
                          input=data, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, check=check)

def operate(q):
    base = Path("/opt/lamp/swe-base")
    work = Path("/tmp/testbed")
    scratch = os.statvfs("/tmp")
    if not os.statvfs("/").f_flag & os.ST_RDONLY or not 0 < scratch.f_blocks * scratch.f_frsize <= int(os.environ["LAMP_SWE_QUOTA_BYTES"]):
        raise ValueError("unexpected instance filesystem capacity")
    if os.readlink("/testbed") != str(work) or work.exists() or work.is_symlink() or not (base/".git").is_dir():
        raise ValueError("unexpected instance filesystem layout")
    os.chdir(base)
    commit = q["base_commit"]
    if git("rev-parse", "HEAD").stdout.decode().strip() != commit or git("diff", "--name-only", "HEAD").stdout:
        raise ValueError("unexpected base tree")
    if q["operation"] == "read":
        p = PurePosixPath(q["path"])
        if p.name == ".lamp-files":
            directory = str(p.parent)
            tree = commit if directory == "." else commit + ":" + directory
            names = git("ls-tree", "--name-only", "-z", tree, check=False)
            if names.returncode: return {"text": "Directory unavailable"}
            entries = names.stdout.decode("utf-8", errors="replace").strip("\0").split("\0")
            return {"text": "\n".join(entries)[:64000]}
        target = commit + ":" + str(p)
        size = git("cat-file", "-s", target, check=False)
        if size.returncode or int(size.stdout)>65536 or git("cat-file","-t",target).stdout.strip()!=b"blob":
            return {"text":"File unavailable or exceeds 64 KiB"}
        return {"text":git("cat-file","blob",target).stdout.decode("utf-8",errors="replace")}
    # Keep the exact source checkout, including ignored build outputs required
    # by editable installs. Git metadata, patches and test logs share one quota.
    shutil.copytree(base, work, symlinks=True)
    os.chdir(work)
    # Git's cached inode and ownership metadata came from the immutable image.
    # Refresh it after copying so --index checks the actual new working tree.
    git("update-index", "--refresh")
    patch = q.get("patch","")
    if patch:
        applied = git("apply","--index","--whitespace=nowarn","-",data=patch.encode(),check=False)
        if applied.returncode:
            return {"invalid_patch":True}
    if q["operation"] == "diff":
        b = git("diff","--no-ext-diff","--no-textconv","--binary",commit).stdout
        if len(b)>1048576: return {"invalid_patch":True}
        return {"text":b.decode("utf-8")}
    oracle = q["oracle"]
    ids = oracle["fail_to_pass"] + (oracle.get("pass_to_pass") or [])
    # The pinned official harness applies the held-out test patch itself.
    from swebench.harness.constants import MAP_REPO_VERSION_TO_SPECS
    from swebench.harness.test_spec.create_scripts import make_eval_script_list
    from swebench.harness.grading import get_logs_eval
    record = dict(instance_id=q["instance_id"], repo=q["repo"], base_commit=commit,
                  version=oracle["version"], test_patch=oracle["test_patch"],
                  FAIL_TO_PASS=oracle["fail_to_pass"], PASS_TO_PASS=oracle.get("pass_to_pass") or [])
    steps = make_eval_script_list(record, MAP_REPO_VERSION_TO_SPECS[record["repo"]][record["version"]],
                                  "testbed", "/testbed", commit, record["test_patch"])
    with tempfile.NamedTemporaryFile() as log:
        # Keep task stdout and stderr within the sandbox. Only typed statuses leave it.
        subprocess.run(["/bin/bash","-uxo","pipefail"], input=("\n".join(steps)+"\n").encode(),
                       stdout=log, stderr=subprocess.STDOUT)
        if os.fstat(log.fileno()).st_size > 32<<20: raise ValueError("oversize test output")
        results, valid = get_logs_eval(SimpleNamespace(**record),log.name)
        if not valid: raise ValueError("official harness did not produce a test report")
    def status(name):
        value = results.get(name)
        if value in ("PASSED","XFAIL"): return "PASSED"
        if value in ("FAILED","ERROR"): return "FAILED"
        return "MISSING"
    return {"tests":{name:status(name) for name in ids}}

print(json.dumps(operate(json.load(sys.stdin)),ensure_ascii=False))
