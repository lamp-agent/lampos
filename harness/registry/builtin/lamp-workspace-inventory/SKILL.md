---
name: lamp-workspace-inventory
description: List visible files and directories in the current session workspace.
sandbox: personal_computer
---
Run scripts/inventory.py without arguments to find files produced in the current
session. The JSON result includes up to 100 entries, sorted by name, and the total
number found. The script inspects only the current directory. See
references/output.md for the field descriptions.
