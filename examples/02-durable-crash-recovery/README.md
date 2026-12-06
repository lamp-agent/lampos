# 02 · Durable Crash Recovery & `Last-Event-ID` Resume

LampOS executes every agent turn as a **PostgreSQL-leased durable state machine** with step checkpoints, idempotent tool operation IDs, and fencing epochs.

If a runtime pod is `SIGKILL`ed mid-turn, a peer replica claims the lease at `lease_epoch + 1`, reconciles external jobs without duplicate side effects, and your client seamlessly resumes SSE streaming using `Last-Event-ID`.

```bash
PYTHONPATH=../../sdk/python python3 resume_after_crash.py
```
