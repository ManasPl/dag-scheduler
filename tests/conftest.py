import asyncio
import os
from dataclasses import replace
from pathlib import Path

import asyncpg
import pytest

from dagsched import store
from dagsched.config import Settings
from dagsched.db import create_pool, migrate
from dagsched.registry import load_dags

ADMIN = os.environ.get("TEST_ADMIN_DATABASE_URL", "postgresql://sched:sched@localhost:5437/sched")
TEST_DB = os.environ.get("TEST_DATABASE_URL", "postgresql://sched:sched@localhost:5437/sched_test")
DAGS = str(Path(__file__).parent / "dags")
TABLES = "task_effects, task_attempts, task_instances, dag_runs, workers, dags"


def pytest_sessionstart(session):
    async def prepare():
        admin = await asyncpg.connect(ADMIN)
        if not await admin.fetchval("SELECT 1 FROM pg_database WHERE datname = 'sched_test'"):
            await admin.execute("CREATE DATABASE sched_test")
        await admin.close()
        pool = await create_pool(TEST_DB)
        await migrate(pool)
        await pool.close()

    asyncio.run(prepare())


def settings(**over) -> Settings:
    # Short leases so lost-worker tests finish in seconds.
    base = Settings(
        database_url=TEST_DB,
        dags_folder=DAGS,
        lease_seconds=2.0,
        heartbeat_seconds=0.5,
        scheduler_tick_seconds=0.2,
        worker_poll_seconds=0.2,
    )
    return replace(base, **over)


@pytest.fixture
async def pool():
    p = await create_pool(TEST_DB, max_size=30)
    await p.execute(f"TRUNCATE {TABLES} RESTART IDENTITY CASCADE")
    async with p.acquire() as conn:
        await store.sync_dags(conn, load_dags(DAGS))
    yield p
    await p.close()


async def task_states(pool, run_id: int) -> dict[str, str]:
    rows = await pool.fetch("SELECT task_id, state FROM task_instances WHERE run_id = $1", run_id)
    return {r["task_id"]: r["state"] for r in rows}


async def wait_for_run(pool, run_id: int, seconds: float = 30) -> str:
    async with asyncio.timeout(seconds):
        while True:  # noqa: ASYNC110 (polling the database is the point here)
            st = await pool.fetchval("SELECT state FROM dag_runs WHERE id = $1", run_id)
            if st in ("success", "failed"):
                return st
            await asyncio.sleep(0.1)
