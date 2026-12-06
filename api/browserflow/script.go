package browserflow

const (
	ScriptPath   = "scripts/replay_workflow.py"
	ManifestPath = "references/workflow.json"
)

// Script is the only replay program accepted by guestd. Its private standard
// streams carry one-based step numbers and acknowledgements. The session tab,
// selectors, typed inputs and browser transport stay under daemon control.
const Script = `#!/usr/bin/python3
import json
import os
import sys

if not os.environ.get("LAMP_SESSION_ID"):
    sys.exit(126)

root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
with open(os.path.join(root, "references", "workflow.json"), encoding="utf-8") as source:
    workflow = json.load(source)

for index in range(1, len(workflow["steps"]) + 1):
    print(index, flush=True)
    outcome = sys.stdin.readline()
    if outcome == "DRIFT\n":
        sys.exit(75)
    if outcome != "OK\n":
        sys.exit(126)
`
