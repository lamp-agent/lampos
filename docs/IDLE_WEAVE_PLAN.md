# LampOS idle memory scheduling

The Scheduler looks for an active, idle session with uncovered memory evidence on every eligible tick. As a deployment accumulates rooms, a tick that finds no work can spend most of its time walking recent sessions.

[Migration 0007](../deploy/postgres/migrations/0007_scheduler_and_temporal_memory.up.sql) defines `sessions_idle_weave` on activity time and session ID for active sessions whose physical tail is above the memory cursor. [Migration 0010](../deploy/postgres/migrations/0010_session_timeline_and_mission_control.up.sql) bounds a present active head by the physical tail. A missing active head falls back to the physical tail.

The [candidate query](../scheduler/pulse_runs.go) includes the literal physical-tail predicate so PostgreSQL can use that partial index. This condition follows from the visible-head check. Both checks stay in place. For a physical tail of 12, a memory cursor of 5 and a rewind to 3, the physical tail test passes but the session has no new visible evidence. The query still caps the selected range at the active head or 64 events and skips locked rooms.

## Reproduce the plan comparison

Use Linux with the repository Go toolchain, Python 3.11+ and a local Docker engine. The [runner](../deploy/tests/idle_weave_plan.py) starts a private PostgreSQL 17 database with the repository migrations. Run from the repository root.

```sh
GOMAXPROCS=2 python3 deploy/tests/idle_weave_plan.py > idle-weave.jsonl
```

The [test](../scheduler/idle_weave_test.go) compares the production query with the same query minus the redundant predicate. It checks both directions of `EXCEPT ALL` over every eligible session and both sequence bounds in one snapshot. A separate test exercises `Pulse.Tick` with a locked session, a legacy head, covered and rewound tails, a retry delay and a fresh room.

The plan fixture has 32,768 recently active synthetic session rows and a 168-hour idle threshold. The fresh case has no due work. The sparse case adds one visible tail and one hidden by rewind. After `ANALYZE sessions`, each case warms up both plans once and alternates the execution order in ten measured pairs. `EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON)` runs the actual ordered, locking candidate selection. The script reports planning and execution separately and counts shared buffer hits plus reads at the plan root.

## Local measurement

On a shared WSL host with PostgreSQL 17.12, both directions of the set comparison were empty in each case. The existing idle index appeared in all ten candidate plans per case and none of the baseline plans. Planning alone took about 2.2 ms longer with the additional predicate. The final column uses the median of each observation's planning plus execution time.

| Case | Execution median, ms | Shared blocks, median | Planning plus execution median, ms | Combined ratio |
| --- | ---: | ---: | ---: | ---: |
| Fresh | 42.741 → 0.153 | 866 → 2 | 50.3795 → 10.326 | 4.88× |
| Sparse | 38.342 → 0.230 | 873 → 18 | 46.485 → 10.182 | 4.57× |

Ratios divide the baseline median by the candidate median. Shared blocks count buffer visits, including cache hits. These measurements cover one SQL selection on synthetic projections. Overall Scheduler latency also depends on other work, production data distribution, cache residency and concurrent transactions.
