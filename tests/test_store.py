import asyncio
from datetime import UTC, datetime, timedelta

from dagsched import store
from tests.conftest import TEST_DB, task_states


async def worker(pool, name="w") -> int:
    async with pool.acquire() as c:
        return await store.register_worker(c, name, "test-host", 1)


async def start(pool, dag: str, when: datetime | None = None) -> int:
    async with pool.acquire() as c:
        run = await store.trigger_run(c, dag, when)
        await store.start_queued_runs(c)
    return run


async def test_scheduled_run_is_created_once(pool):
    await pool.execute("UPDATE dags SET schedule = '30 1 * * *', created_at = '2026-01-01' WHERE name = 'simple'")
    now = datetime(2026, 12, 23, 9, 0, tzinfo=UTC)
    async with pool.acquire() as c:
        first = await store.create_scheduled_runs(c, now)
        again = await store.create_scheduled_runs(c, now + timedelta(minutes=5))  # same due time
    assert len(first) == 1 and again == []
    row = await pool.fetchrow("SELECT dag_name, logical_date, trigger FROM dag_runs")
    assert row["logical_date"] == datetime(2026, 12, 23, 1, 30, tzinfo=UTC) and row["trigger"] == "schedule"


async def test_no_run_for_times_before_the_dag_existed_or_when_paused(pool):
    await pool.execute(
        "UPDATE dags SET schedule = '30 1 * * *', created_at = '2026-12-23 05:00+00' WHERE name = 'simple'"
    )
    async with pool.acquire() as c:
        assert await store.create_scheduled_runs(c, datetime(2026, 12, 23, 9, 0, tzinfo=UTC)) == []
        await c.execute("UPDATE dags SET created_at = '2026-01-01', paused = true WHERE name = 'simple'")
        assert await store.create_scheduled_runs(c, datetime(2026, 12, 23, 9, 0, tzinfo=UTC)) == []


async def test_concurrent_schedulers_create_one_run(pool):
    """Two schedulers racing on the same due time: the unique constraint lets one win."""
    await pool.execute("UPDATE dags SET schedule = '*/5 * * * *', created_at = '2026-01-01' WHERE name = 'simple'")
    now = datetime(2026, 12, 23, 9, 2, tzinfo=UTC)

    async def one():
        async with pool.acquire() as c:
            return await store.create_scheduled_runs(c, now)

    results = await asyncio.gather(*(one() for _ in range(8)))
    assert sum(len(r) for r in results) == 1
    assert await pool.fetchval("SELECT count(*) FROM dag_runs") == 1


async def test_start_creates_tasks_and_queues_roots(pool):
    run = await start(pool, "simple")
    assert await task_states(pool, run) == {"first": "queued", "second": "pending", "shell_step": "pending"}


async def test_max_active_runs(pool):
    t0 = datetime(2026, 12, 23, tzinfo=UTC)
    async with pool.acquire() as c:
        for i in range(4):
            await store.trigger_run(c, "wide", t0 + timedelta(hours=i))
        assert await store.start_queued_runs(c) == 2  # wide allows 2 at once
        assert await store.start_queued_runs(c) == 0
    states = [r["state"] for r in await pool.fetch("SELECT state FROM dag_runs ORDER BY logical_date")]
    assert states == ["running", "running", "queued", "queued"]  # oldest first


async def test_concurrent_claims_never_share_a_task(pool):
    """SKIP LOCKED: 10 workers grabbing at once from 10 queued tasks each get a different one."""
    await start(pool, "wide")
    wids = [await worker(pool, f"w{i}") for i in range(10)]

    async def grab(wid):
        async with pool.acquire() as c:
            return await store.claim(c, wid, 30)

    claimed = await asyncio.gather(*(grab(w) for w in wids))
    assert all(claimed)
    assert len({c.ti_id for c in claimed}) == 10
    async with pool.acquire() as c:
        assert await store.claim(c, wids[0], 30) is None  # queue is empty


async def test_success_queues_downstream_and_finishes_run(pool):
    run = await start(pool, "simple")
    wid = await worker(pool)
    async with pool.acquire() as c:
        for expected in ("first", "second", "shell_step"):
            claimed = await store.claim(c, wid, 30)
            assert claimed.task_id == expected
            assert await store.finish(c, claimed, wid, True, "success") == "success"
            await store.resolve_dependencies(c)
        assert await store.finish_runs(c) == 1
    assert await pool.fetchval("SELECT state FROM dag_runs WHERE id = $1", run) == "success"


async def test_failure_retries_with_backoff_then_propagates_down_the_chain(pool):
    run = await start(pool, "broken")
    wid = await worker(pool)
    async with pool.acquire() as c:
        try1 = await store.claim(c, wid, 30)
        assert await store.finish(c, try1, wid, False, "failed", "boom") == "queued"
        wait = await c.fetchval("SELECT next_try_at - now() FROM task_instances WHERE id = $1", try1.ti_id)
        assert timedelta(0) < wait <= timedelta(seconds=0.2)  # retry_delay 0.2 s
        assert await store.claim(c, wid, 30) is None  # not before next_try_at
        await asyncio.sleep(0.25)
        try2 = await store.claim(c, wid, 30)
        assert try2.try_number == 2
        assert await store.finish(c, try2, wid, False, "failed", "boom") == "failed"  # out of tries
        await store.resolve_dependencies(c)
        await store.finish_runs(c)
    # One pass carries the failure down the whole chain.
    assert await task_states(pool, run) == {
        "boom": "failed",
        "after_boom": "upstream_failed",
        "two_after_boom": "upstream_failed",
    }
    assert await pool.fetchval("SELECT state FROM dag_runs WHERE id = $1", run) == "failed"
    attempts = await pool.fetch("SELECT try_number, state, error FROM task_attempts ORDER BY try_number")
    assert [(a["try_number"], a["state"]) for a in attempts] == [(1, "failed"), (2, "failed")]


async def test_dead_worker_is_reaped_and_fenced_off(pool):
    """Worker A claims, then goes silent. Its lease expires, the task is retried by B, and
    A's late heartbeat and result are both rejected (KNOWLEDGE.md sections 5 and 6)."""
    await start(pool, "wide")  # its tasks have retries
    a, b = await worker(pool, "a"), await worker(pool, "b")
    async with pool.acquire() as c:
        stale = await store.claim(c, a, 0.3)
        await asyncio.sleep(0.4)
        reaped = await store.reap_expired_leases(c)
        assert reaped == [(stale.ti_id, "queued")]
        lost = await c.fetchrow(
            "SELECT state, error FROM task_attempts WHERE ti_id = $1 AND try_number = 1", stale.ti_id
        )
        assert lost["state"] == "lost" and "lease expired" in lost["error"]
        await c.execute("UPDATE task_instances SET next_try_at = now() WHERE id = $1", stale.ti_id)

        fresh = await store.claim(c, b, 30)
        assert (fresh.ti_id, fresh.try_number) == (stale.ti_id, 2)
        assert await store.heartbeat(c, stale, a, 30) is False
        assert await store.finish(c, stale, a, True, "success") is None  # fenced
        assert await store.heartbeat(c, fresh, b, 30) is True
        assert await store.finish(c, fresh, b, True, "success") == "success"


async def test_reaper_and_finish_race(pool):
    """The lease expires just as the worker reports success: exactly one of them wins."""
    await start(pool, "wide")  # its tasks have retries
    wid = await worker(pool)
    async with pool.acquire() as c:
        claimed = await store.claim(c, wid, 0.2)
    await asyncio.sleep(0.3)

    async def reap():
        async with pool.acquire() as c:
            return await store.reap_expired_leases(c)

    async def report():
        async with pool.acquire() as c:
            return await store.finish(c, claimed, wid, True, "success")

    reaped, finished = await asyncio.gather(reap(), report())
    assert (reaped == []) != (finished is None)  # one or the other, never both
    state = await pool.fetchval("SELECT state FROM task_instances WHERE id = $1", claimed.ti_id)
    assert state == ("success" if finished else "queued")


async def test_effect_recorded_once_per_key(pool):
    await start(pool, "simple")
    wid = await worker(pool)
    async with pool.acquire() as c:
        cl = await store.claim(c, wid, 30)
        assert await store.record_effect(c, cl.idempotency_key, cl.ti_id, 1, {"x": 1}) is True
        assert await store.record_effect(c, cl.idempotency_key, cl.ti_id, 2, {"x": 2}) is False
        assert await c.fetchval("SELECT payload FROM task_effects") == {"x": 1}


async def test_only_one_leader():
    import asyncpg

    a, b = await asyncpg.connect(TEST_DB), await asyncpg.connect(TEST_DB)
    try:
        assert await a.fetchval("SELECT pg_try_advisory_lock(999001)") is True
        assert await b.fetchval("SELECT pg_try_advisory_lock(999001)") is False
        await a.close()  # leader dies: its connection closes and the lock is released
        assert await b.fetchval("SELECT pg_try_advisory_lock(999001)") is True
    finally:
        await b.close()
