"""A real scheduler and real workers, running real task processes."""

import asyncio
import os
import signal
import subprocess
import sys

from dagsched import scheduler, store
from dagsched.config import ROOT
from dagsched.worker import Worker
from tests.conftest import DAGS, TEST_DB, settings, task_states, wait_for_run
from tests.dags.test_dags import WIDE


class Cluster:
    """Scheduler + in-process workers, stopped cleanly at the end of the test."""

    def __init__(self, workers: int = 1, slots: int = 2):
        self.s = settings()
        self.stop = asyncio.Event()
        self.tasks = [asyncio.create_task(scheduler.run(self.s, self.stop))]
        self.tasks += [asyncio.create_task(Worker(self.s, f"w{i}", slots).run(self.stop)) for i in range(workers)]

    async def close(self):
        self.stop.set()
        await asyncio.gather(*self.tasks, return_exceptions=True)


async def trigger(pool, dag: str) -> int:
    async with pool.acquire() as c:
        return await store.trigger_run(c, dag)


async def test_simple_dag_runs_in_order_with_logs(pool):
    cluster = Cluster()
    try:
        run = await trigger(pool, "simple")
        assert await wait_for_run(pool, run) == "success"
    finally:
        await cluster.close()
    rows = await pool.fetch(
        """SELECT ti.task_id, a.log, a.started_at, a.ended_at FROM task_attempts a
           JOIN task_instances ti ON ti.id = a.ti_id ORDER BY a.started_at"""
    )
    assert [r["task_id"] for r in rows] == ["first", "second", "shell_step"]
    assert rows[1]["started_at"] >= rows[0]["ended_at"]  # second waited for first
    assert "hello from first try 1" in rows[0]["log"]
    assert "shell says simple:" in rows[2]["log"] and ":shell_step" in rows[2]["log"]  # idempotency key passed in


async def test_failure_flows_downstream(pool):
    cluster = Cluster()
    try:
        run = await trigger(pool, "broken")
        assert await wait_for_run(pool, run) == "failed"
    finally:
        await cluster.close()
    assert await task_states(pool, run) == {
        "boom": "failed",
        "after_boom": "upstream_failed",
        "two_after_boom": "upstream_failed",
    }
    log = await pool.fetchval("SELECT log FROM task_attempts WHERE try_number = 2")
    assert "RuntimeError: boom on try 2" in log


async def test_timeout_kills_the_task(pool):
    cluster = Cluster()
    try:
        run = await trigger(pool, "slow")
        assert await wait_for_run(pool, run, seconds=15) == "failed"
    finally:
        await cluster.close()
    a = await pool.fetchrow("SELECT state, error, ended_at - started_at AS took FROM task_attempts")
    assert a["state"] == "timeout" and a["error"] == "timed out after 1s"
    assert a["took"].total_seconds() < 5


async def test_killed_workers_lose_nothing_and_effects_happen_once(pool):
    """Three worker processes; two are SIGKILLed while tasks run. Every task still succeeds,
    and each task's effect is recorded exactly once (KNOWLEDGE.md sections 5-7)."""
    env = {**os.environ, "DATABASE_URL": TEST_DB, "DAGS_FOLDER": DAGS, "LEASE_SECONDS": "2", "HEARTBEAT_SECONDS": "0.5"}

    def spawn(i):
        return subprocess.Popen(
            [sys.executable, "-m", "dagsched.worker", "--name", f"p{i}", "--slots", "2"],
            cwd=ROOT,
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )

    procs = [spawn(i) for i in range(3)]
    stop = asyncio.Event()
    sched = asyncio.create_task(scheduler.run(settings(), stop))
    try:
        run = await trigger(pool, "wide")
        # Wait until tasks are running on the workers, then kill two of them mid-task.
        async with asyncio.timeout(15):
            while (  # noqa: ASYNC110 (polling the database is the point here)
                await pool.fetchval("SELECT count(DISTINCT worker_id) FROM task_instances WHERE state = 'running'") < 3
            ):
                await asyncio.sleep(0.05)
        for p in procs[:2]:
            p.send_signal(signal.SIGKILL)
        assert await wait_for_run(pool, run, seconds=60) == "success"
    finally:
        stop.set()
        await sched
        for p in procs:
            if p.poll() is None:
                p.terminate()
            p.wait()

    assert set((await task_states(pool, run)).values()) == {"success"}
    assert await pool.fetchval("SELECT count(*) FROM task_attempts WHERE state = 'lost'") >= 2
    effects = await pool.fetch("SELECT idempotency_key FROM task_effects")
    assert len(effects) == WIDE == len({e["idempotency_key"] for e in effects})


async def test_worker_starts_on_an_empty_database():
    """Workers may start before the scheduler: they create the tables themselves."""
    import asyncpg

    from tests.conftest import ADMIN

    admin = await asyncpg.connect(ADMIN)
    await admin.execute("DROP DATABASE IF EXISTS sched_empty WITH (FORCE)")
    await admin.execute("CREATE DATABASE sched_empty")
    try:
        url = TEST_DB.rsplit("/", 1)[0] + "/sched_empty"
        w = Worker(settings(database_url=url), "early", 1)
        await w.start()
        assert w.id == 1
        await w.pool.close()
    finally:
        await admin.execute("DROP DATABASE IF EXISTS sched_empty WITH (FORCE)")
        await admin.close()
