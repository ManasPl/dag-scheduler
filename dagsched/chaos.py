"""Chaos benchmark: run chaos_demo many times while killing workers at random.

  python -m dagsched.chaos --runs 10 --workers 3 --kill-every 8

Two phases on a separate database (sched_chaos): first with no failures (the baseline),
then the same runs while a random worker is SIGKILLed every few seconds and restarted
after 3 s. Uses the real lease settings (15 s lease, 5 s heartbeat). Writes
docs/chaos-results.md.
"""

import argparse
import asyncio
import os
import platform
import random
import signal
import statistics
import subprocess
import sys
import time
from datetime import UTC, datetime

import asyncpg

from dagsched.config import ROOT, Settings
from dagsched.db import create_pool, migrate

ADMIN = os.environ.get("CHAOS_ADMIN_DATABASE_URL", "postgresql://sched:sched@localhost:5437/sched")
DB = os.environ.get("CHAOS_DATABASE_URL", "postgresql://sched:sched@localhost:5437/sched_chaos")
TABLES = "task_effects, task_attempts, task_instances, dag_runs, workers, dags"


def pct(v: list[float], p: float) -> float:
    s = sorted(v)
    return s[min(len(s) - 1, round(p / 100 * (len(s) - 1)))] if s else float("nan")


async def reset() -> None:
    admin = await asyncpg.connect(ADMIN)
    if not await admin.fetchval("SELECT 1 FROM pg_database WHERE datname = 'sched_chaos'"):
        await admin.execute("CREATE DATABASE sched_chaos")
    await admin.close()
    pool = await create_pool(DB)
    await migrate(pool)
    await pool.execute(f"TRUNCATE {TABLES} RESTART IDENTITY CASCADE")
    await pool.close()


class Fleet:
    def __init__(self, n: int, slots: int):
        self.env = {**os.environ, "DATABASE_URL": DB}
        self.slots = slots
        self.workers: list[subprocess.Popen] = []
        self.kills: list[tuple[int, float]] = []  # (pid, wall-clock time of the kill)
        self.sched = self._spawn(["dagsched.scheduler"])
        self.n = 0
        for _ in range(n):
            self.add_worker()

    def _spawn(self, args):
        return subprocess.Popen(
            [sys.executable, "-m", *args],
            cwd=ROOT,
            env=self.env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )

    def add_worker(self) -> None:
        self.n += 1
        self.workers.append(self._spawn(["dagsched.worker", "--name", f"chaos-{self.n}", "--slots", str(self.slots)]))

    def kill_random(self) -> int:
        alive = [w for w in self.workers if w.poll() is None]
        victim = random.choice(alive)
        self.kills.append((victim.pid, time.time()))
        # Only the worker dies. Its task processes run in their own process groups and carry on as
        # orphans: they may still finish and record effects after the task was handed to someone else.
        os.killpg(victim.pid, signal.SIGKILL)
        victim.wait()
        return victim.pid

    def stop(self) -> None:
        for p in [self.sched, *self.workers]:
            if p.poll() is None:
                os.killpg(p.pid, signal.SIGTERM)
        for p in [self.sched, *self.workers]:
            try:
                p.wait(timeout=20)
            except subprocess.TimeoutExpired:
                os.killpg(p.pid, signal.SIGKILL)


async def phase(pool, runs: int, chaos: bool, a) -> dict:
    fleet = Fleet(a.workers, a.slots)
    try:
        # Wait for the scheduler to load the DAGs.
        async with asyncio.timeout(30):
            while not await pool.fetchval("SELECT 1 FROM dags WHERE name = 'chaos_demo'"):  # noqa: ASYNC110
                await asyncio.sleep(0.2)
        base = datetime.now(UTC)
        ids = []
        for i in range(runs):
            ids.append(
                await pool.fetchval(
                    """INSERT INTO dag_runs(dag_name, logical_date, trigger)
                       VALUES ('chaos_demo', $1, 'manual') RETURNING id""",
                    base.replace(microsecond=i),
                )
            )
        t0 = time.monotonic()
        next_kill = t0 + a.kill_every
        restarts: list[float] = []
        while True:
            left = await pool.fetchval(
                "SELECT count(*) FROM dag_runs WHERE id = ANY($1) AND state IN ('queued', 'running')", ids
            )
            if left == 0:
                break
            now = time.monotonic()
            if chaos and now >= next_kill:
                pid = fleet.kill_random()
                print(f"  killed worker pid {pid}", flush=True)
                restarts.append(now + 3)
                next_kill = now + a.kill_every
            for r in [r for r in restarts if now >= r]:
                restarts.remove(r)
                fleet.add_worker()
            if now - t0 > a.max_seconds:
                raise TimeoutError("runs did not finish in time")
            await asyncio.sleep(0.2)
        elapsed = time.monotonic() - t0
    finally:
        fleet.stop()

    states = dict(await pool.fetch("SELECT state, count(*) FROM dag_runs WHERE id = ANY($1) GROUP BY state", ids))
    durations = [
        r["d"]
        for r in await pool.fetch(
            "SELECT extract(epoch FROM ended_at - started_at)::float AS d FROM dag_runs WHERE id = ANY($1)", ids
        )
    ]
    attempts = dict(
        await pool.fetch(
            """SELECT a.state, count(*) FROM task_attempts a JOIN task_instances ti ON ti.id = a.ti_id
           WHERE ti.run_id = ANY($1) GROUP BY a.state""",
            ids,
        )
    )
    tasks = await pool.fetchval("SELECT count(*) FROM task_instances WHERE run_id = ANY($1)", ids)
    work_tasks = await pool.fetchval(
        "SELECT count(*) FROM task_instances WHERE run_id = ANY($1) AND task_id LIKE 'work_%'", ids
    )
    effects = await pool.fetchval(
        "SELECT count(*) FROM task_effects e JOIN task_instances ti ON ti.id = e.ti_id WHERE ti.run_id = ANY($1)", ids
    )
    # Recovery: from a kill to the next attempt of each task that was running on the killed worker.
    recovery = []
    for pid, killed_at in fleet.kills:
        rows = await pool.fetch(
            """SELECT (SELECT min(b.started_at) FROM task_attempts b
                       WHERE b.ti_id = a.ti_id AND b.try_number > a.try_number)
                      AS next_start
               FROM task_attempts a JOIN workers w ON w.id = a.worker_id
               WHERE w.pid = $1 AND a.state = 'lost'""",
            pid,
        )
        recovery += [r["next_start"].timestamp() - killed_at for r in rows if r["next_start"]]
    return {
        "runs": runs,
        "states": states,
        "elapsed": elapsed,
        "durations": durations,
        "attempts": attempts,
        "tasks": tasks,
        "work_tasks": work_tasks,
        "effects": effects,
        "kills": len(fleet.kills),
        "recovery": recovery,
    }


def render(a, base: dict, chaos: dict) -> str:
    s = Settings()

    def row(name, f):
        return f"| {name} | {f(base)} | {f(chaos)} |"

    def att(x, k):
        return x["attempts"].get(k, 0)

    lines = [
        "# Chaos test results",
        "",
        f"Run on {datetime.now(UTC):%Y-%m-%d %H:%M} UTC on {platform.machine()} "
        f"({os.cpu_count()} cores, {platform.system()}). Postgres 16 in Docker on the same machine.",
        "",
        f"`chaos_demo` was run {a.runs} times per phase. Each run has 15 tasks: a start task, 12 parallel work tasks "
        "(1 to 4 s each, each recording one effect with its idempotency key), a task that fails twice before "
        "succeeding, and a summary that checks exactly 12 effects were recorded.",
        "",
        f"{a.workers} workers with {a.slots} slots each. Lease {s.lease_seconds:g} s, heartbeat "
        f"{s.heartbeat_seconds:g} s. In the chaos phase a random worker process was killed with SIGKILL every "
        f"{a.kill_every:g} s, and a new worker started 3 s later. The killed worker's task processes kept running "
        "as orphans, so some tasks really ran twice: once as an orphan, once after being reclaimed. The effect "
        "count shows whether that ever doubled an effect.",
        "",
        "| Measure | No failures | Workers killed |",
        "| --- | --- | --- |",
        row("Workers killed", lambda x: x["kills"]),
        row("Runs succeeded", lambda x: f"{x['states'].get('success', 0)} / {x['runs']}"),
        row(
            "Tasks succeeded",
            lambda x: f"{x['tasks']} / {x['tasks']}" if x["states"].get("success", 0) == x["runs"] else "see runs",
        ),
        row("Effects recorded (should equal work tasks)", lambda x: f"{x['effects']} / {x['work_tasks']}"),
        row("Attempts lost to killed workers", lambda x: att(x, "lost")),
        row("Planned failures (flaky task)", lambda x: att(x, "failed")),
        row("Total attempts", lambda x: sum(x["attempts"].values())),
        row(
            "Time to recover a lost task (kill → next attempt starts)",
            lambda x: (
                f"median {statistics.median(x['recovery']):.1f} s, max {max(x['recovery']):.1f} s"
                if x["recovery"]
                else "n/a"
            ),
        ),
        row(
            "Run duration",
            lambda x: f"median {statistics.median(x['durations']):.1f} s, p95 {pct(x['durations'], 95):.1f} s",
        ),
        row("Wall time for all runs", lambda x: f"{x['elapsed']:.0f} s"),
        "",
        "Recovery takes about one lease length: a killed worker can't say it died, so its tasks are "
        "reclaimed when its lease runs out. A shorter lease recovers faster but needs more frequent heartbeats.",
        "",
        f"Command: `python -m dagsched.chaos --runs {a.runs} --workers {a.workers} --slots {a.slots} "
        f"--kill-every {a.kill_every:g}`",
        "",
    ]
    return "\n".join(lines)


async def main(a) -> None:
    random.seed(a.seed)
    await reset()
    pool = await create_pool(DB, max_size=4)
    try:
        print("Phase 1: no failures", flush=True)
        base = await phase(pool, a.runs, False, a)
        await pool.execute(f"TRUNCATE {TABLES} RESTART IDENTITY CASCADE")
        print("Phase 2: killing workers", flush=True)
        chaos = await phase(pool, a.runs, True, a)
    finally:
        await pool.close()
    report = render(a, base, chaos)
    print(report)
    out = ROOT / "docs" / "chaos-results.md"
    out.parent.mkdir(exist_ok=True)
    out.write_text(report)
    print(f"Written to {out}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--runs", type=int, default=10)
    ap.add_argument("--workers", type=int, default=3)
    ap.add_argument("--slots", type=int, default=2)
    ap.add_argument("--kill-every", type=float, default=8.0)
    ap.add_argument("--max-seconds", type=float, default=900)
    ap.add_argument("--seed", type=int, default=7)
    asyncio.run(main(ap.parse_args()))
