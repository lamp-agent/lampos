#!/usr/bin/env python3
# Usage: review.py reads JSON with before and after text snapshots, optional find and assertions.
"""Compare bounded source snapshots offline, without running the repository."""
import difflib
import json
import sys


def require(ok):
    if not ok:
        raise ValueError()


def snapshot(value):
    require(isinstance(value, str) and len(value) <= 32000 and "\x00" not in value)
    lines = value.splitlines()
    require(len(lines) <= 1000 and all(len(line) <= 2048 for line in lines))
    return lines


def review(request):
    require(isinstance(request, dict) and request.keys() <= {"before", "after", "find", "assertions"})
    before, after = snapshot(request["before"]), snapshot(request["after"])
    needle = request.get("find")
    require(needle is None or isinstance(needle, str) and 0 < len(needle) <= 256)
    matches = [i for i, line in enumerate(after, 1) if needle and needle in line]
    checks = request.get("assertions", [])
    require(isinstance(checks, list) and len(checks) <= 32)
    results = []
    for check in checks:
        require(isinstance(check, dict) and set(check) == {"line", "equals"})
        line, expected = check["line"], check["equals"]
        require(type(line) is int and 1 <= line <= 1000 and isinstance(expected, str))
        results.append({"line": line, "passed": line <= len(after) and after[line-1] == expected})
    diff = difflib.unified_diff(before, after, fromfile="before", tofile="after", n=3, lineterm="")
    rows = []
    size = 0
    for line in diff:
        size += len(line.encode()) + 1
        if size > 16384:
            break
        rows.append(line)
    return {"diff": "\n".join(rows), "truncated": size > 16384, "matching_lines": matches,
            "assertions": results, "repository_tests_run": False}


if __name__ == "__main__":
    try:
        raw = sys.stdin.buffer.read(131073)
        require(len(raw) <= 131072)
        print(json.dumps(review(json.loads(raw)), separators=(",", ":")))
    except (KeyError, TypeError, ValueError, RecursionError):
        sys.exit("invalid snapshot request")
