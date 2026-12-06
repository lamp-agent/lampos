# 03 · Multi-Agent Specialist Swarm

LampOS ships with built-in platform specialists (`sys.deep-researcher`, `sys.cross-verifier`, `sys.code-reviewer`, `sys.travel-planner`) coordinated through durable fan-out / fan-in barriers (`WAITING_SUBAGENTS`) with strict recursive token budgets and IFC taint isolation.

```bash
PYTHONPATH=../../sdk/python python3 research_and_verify.py
```
