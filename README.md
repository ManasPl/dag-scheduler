# DAG Scheduler

A small distributed task scheduler, in the spirit of Airflow. You define jobs as **DAGs**: tasks plus the dependencies between them, with retries, timeouts and cron schedules. A scheduler decides what can run. Several workers pick tasks from a queue in Postgres and run them. If a worker dies mid-task, its lease runs out and the task runs again somewhere else, without its effect happening twice.

The demo DAG runs a real pipeline: the daily collection for my [job match engine](https://github.com/ManasPl/job-match-engine). It collects three job boards in parallel, then ranks, then writes a report.

> **Status:** design written; code in progress. The learning notes for every concept are in [KNOWLEDGE.md](KNOWLEDGE.md).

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

## Stack

Python 3.12, asyncpg, PostgreSQL 16, FastAPI and Jinja2 for the web UI, croniter, Docker Compose with several workers, pytest, and GitHub Actions.
