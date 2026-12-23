"""The scheduler: one leader at a time (KNOWLEDGE.md section 11).

  python -m dagsched.scheduler

Each tick the leader: syncs DAG files, creates due runs, starts queued runs, moves
tasks whose upstreams finished, reclaims tasks from dead workers, and closes finished runs.
"""

import asyncio
import logging
import os
import socket
import time
from datetime import UTC, datetime

from dagsched import store
from dagsched.config import Settings
from dagsched.db import connect, create_pool, migrate
from dagsched.registry import load_dags

log = logging.getLogger("scheduler")


async def tick(pool, settings: Settings) -> dict:
    """One pass of the scheduling loop. Every step is safe to repeat."""
    async with pool.acquire() as conn:
        created = await store.create_scheduled_runs(conn, datetime.now(UTC))
        started = await store.start_queued_runs(conn)
        reaped = await store.reap_expired_leases(conn)
        queued, upstream_failed = await store.resolve_dependencies(conn)
        finished = await store.finish_runs(conn)
    for ti, state in reaped:
        log.warning("task instance %s: worker lost (lease expired), now %s", ti, state)
    return {
        "created": len(created),
        "started": started,
        "reaped": len(reaped),
        "queued": queued,
        "upstream_failed": upstream_failed,
        "finished": finished,
    }


async def run(settings: Settings, stop: asyncio.Event | None = None) -> None:
    stop = stop or asyncio.Event()
    pool = await create_pool(settings.database_url)
    await migrate(pool)
    # The leader lock lives on its own connection for as long as we lead. If this process
    # dies, the connection closes and Postgres releases the lock for the standby.
    lock_conn = await connect(settings.database_url)
    me = f"{socket.gethostname()}:{os.getpid()}"
    try:
        said = False
        while not stop.is_set():
            if await lock_conn.fetchval("SELECT pg_try_advisory_lock($1)", settings.leader_lock_id):
                break
            if not said:
                log.info("%s is standby; another scheduler is leader", me)
                said = True
            try:
                await asyncio.wait_for(stop.wait(), timeout=2)
            except TimeoutError:
                pass
        if stop.is_set():
            return
        log.info("%s is now the leader", me)
        last_sync = 0.0
        while not stop.is_set():
            try:
                if time.monotonic() - last_sync >= settings.dag_sync_seconds:
                    dags = load_dags(settings.dags_folder)
                    async with pool.acquire() as conn:
                        await store.sync_dags(conn, dags)
                    last_sync = time.monotonic()
                await tick(pool, settings)
            except Exception:
                log.exception("scheduler tick failed; retrying")
            try:
                await asyncio.wait_for(stop.wait(), timeout=settings.scheduler_tick_seconds)
            except TimeoutError:
                pass
    finally:
        await lock_conn.close()
        await pool.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    try:
        asyncio.run(run(Settings()))
    except KeyboardInterrupt:
        pass
