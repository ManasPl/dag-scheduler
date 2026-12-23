# DAG Scheduler

A small distributed task scheduler, in the spirit of Airflow. You define jobs as **DAGs**: tasks plus the dependencies between them, with retries, timeouts and cron schedules. A scheduler decides what can run. Several workers pick tasks from a queue in Postgres and run them. If a worker dies mid-task, its lease runs out and the task runs again somewhere else, without its effect happening twice.

The demo DAG runs a real pipeline: the daily collection for my [job match engine](https://github.com/ManasPl/job-match-engine). It collects three job boards in parallel, then ranks, then writes a report.

> **Status:** working: scheduler with leader election, workers, web UI, Docker setup, 28 tests and a measured chaos test. The learning notes for every concept are in [KNOWLEDGE.md](KNOWLEDGE.md).

![A run of chaos_demo in the web UI: start, 12 parallel work tasks, a flaky task waiting to retry, and a summary](docs/run-graph.jpg)

## What it shows

- **A queue in Postgres** built on `SELECT ... FOR UPDATE SKIP LOCKED`: many workers, each task claimed by exactly one.
- **Leases, heartbeats and fencing:**
  - A worker holds a task for 15 seconds at a time and renews that hold every 5 seconds.
  - A dead worker's tasks are reclaimed.
  - A worker that lost its lease can't overwrite the new attempt's result.
- **Idempotency:** tasks run at least once, but their effects are recorded exactly once.
- **Retries with exponential backoff, timeouts, and failure that propagates downstream.**
- **Leader election:** two schedulers can run, and only the one holding a Postgres advisory lock acts. If it dies, the standby takes over.
- **Chaos test:** workers are killed with SIGKILL at random during runs, and every task still completes, with each effect recorded once.

## Chaos test

`python -m dagsched.chaos` runs the 15-task `chaos_demo` DAG 10 times. It does that once with no failures, then again while **SIGKILLing a random worker every 8 seconds**. A killed worker's task processes keep running as orphans, so some tasks really do run twice. Full report: [docs/chaos-results.md](docs/chaos-results.md).

| Measure | No failures | Workers killed |
| --- | --- | --- |
| Workers killed | 0 | 15 |
| Runs succeeded | 10 / 10 | **10 / 10** |
| Effects recorded (one per work task) | 120 / 120 | **120 / 120**, no duplicates |
| Attempts lost to killed workers | 0 | 14, all retried elsewhere |
| Time to recover a lost task | n/a | median 14.9 s (about one 15 s lease) |
| Run duration | median 18.3 s | median 30.9 s |

In Docker, killing the **leader scheduler** mid-run handed control to the standby in **2 seconds**, and the run finished normally.

## The demo DAG: my job search pipeline

`dags/job_engine.py` runs [job-match-engine](https://github.com/ManasPl/job-match-engine) every day at 07:00 India time:

```
collect_greenhouse ─┐
collect_lever ──────┼──▶ rank_and_report  →  data/reports/YYYY-MM-DD.md
collect_ashby ──────┘
```

In a real run, the three boards were collected in parallel on three workers, taking 29 s, 45 s and 2 s. The report then took 1 s. Each board retries on its own with a 30 s backoff if its site is down. The report replaces the day's file whole, so a retried run is safe. The DAG is only loaded where job-match-engine is checked out next to this repo, or where `JOB_ENGINE_DIR` points to it.

## Run it

```bash
docker compose up -d postgres                         # Postgres on :5437
python3.12 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
DEMO_ENABLED=1 .venv/bin/python -m dagsched.cluster   # 2 schedulers, 3 workers, UI on http://localhost:8002
.venv/bin/pytest                                      # 28 tests, including SIGKILLed worker processes
.venv/bin/python -m dagsched.chaos                    # the chaos benchmark, about 4 minutes
```

Or everything in containers: `docker compose --profile app up --build`.

The web UI has no login. Run it on your own machine or a private network only. `DEMO_ENABLED=1` adds a **Kill** button for each worker: the worker SIGKILLs itself, and you can watch its tasks come back on other workers.

## Writing a DAG

```python
from dagsched.dag import DAG

dag = DAG("example", schedule="0 2 * * *")          # cron, in UTC

@dag.task(retries=3, retry_delay=10, timeout=120)    # waits 10 s, 20 s, 40 s between tries
def extract(ctx):
    rows = download()
    ctx.record_effect({"rows": len(rows)})          # recorded once, even if the task runs twice

dag.shell("load", "psql -f load.sql", upstream=[extract])
```

Put the file in `dags/`. The scheduler loads it within 30 seconds, and rejects it if it has a cycle or an unknown dependency.

## Stack

Python 3.12, asyncpg, PostgreSQL 16, FastAPI and Jinja2 for the web UI, croniter, Docker Compose with several workers, pytest, and GitHub Actions.
