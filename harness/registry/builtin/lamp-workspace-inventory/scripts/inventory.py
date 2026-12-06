# Usage: inventory.py lists up to 100 visible entries in the current session directory as JSON.
import bisect
import json
import os
import stat


def entries(directory):
    for entry in directory:
        if entry.name.startswith("."):
            continue
        try:
            details = entry.stat(follow_symlinks=False)
        except FileNotFoundError:
            continue
        if stat.S_ISREG(details.st_mode):
            yield {"name": entry.name, "kind": "file", "bytes": details.st_size}
        elif stat.S_ISDIR(details.st_mode):
            yield {"name": entry.name, "kind": "directory"}
        elif stat.S_ISLNK(details.st_mode):
            yield {"name": entry.name, "kind": "link"}
        else:
            yield {"name": entry.name, "kind": "other"}


with os.scandir(".") as directory:
    total = 0
    first = []
    for entry in entries(directory):
        total += 1
        name = entry["name"]
        if len(first) < 100 or name < first[-1][0]:
            bisect.insort(first, (name, entry))
            del first[100:]
print(json.dumps({"entries": [entry for _, entry in first], "total": total}))
