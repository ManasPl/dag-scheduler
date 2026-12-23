# Chaos test results

Run on 2026-12-23 17:59 UTC on arm64 (10 cores, Darwin). Postgres 16 in Docker on the same machine.

`chaos_demo` was run 10 times per phase. Each run has 15 tasks: a start task, 12 parallel work tasks (1 to 4 s each, each recording one effect with its idempotency key), a task that fails twice before succeeding, and a summary that checks exactly 12 effects were recorded.

3 workers with 2 slots each. Lease 15 s, heartbeat 5 s. In the chaos phase a random worker process was killed with SIGKILL every 8 s, and a new worker started 3 s later. The killed worker's task processes kept running as orphans, so some tasks really ran twice: once as an orphan, once after being reclaimed. The effect count shows whether that ever doubled an effect.

| Measure | No failures | Workers killed |
| --- | --- | --- |
| Workers killed | 0 | 15 |
| Runs succeeded | 10 / 10 | 10 / 10 |
| Tasks succeeded | 150 / 150 | 150 / 150 |
| Effects recorded (should equal work tasks) | 120 / 120 | 120 / 120 |
| Attempts lost to killed workers | 0 | 14 |
| Planned failures (flaky task) | 20 | 20 |
| Total attempts | 170 | 184 |
| Time to recover a lost task (kill → next attempt starts) | n/a | median 14.9 s, max 19.0 s |
| Run duration | median 18.3 s, p95 29.4 s | median 30.9 s, p95 68.9 s |
| Wall time for all runs | 75 s | 130 s |

Recovery takes about one lease length: a killed worker can't say it died, so its tasks are reclaimed when its lease runs out. A shorter lease recovers faster but needs more frequent heartbeats.

Command: `python -m dagsched.chaos --runs 10 --workers 3 --slots 2 --kill-every 8`
