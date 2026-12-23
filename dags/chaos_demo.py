"""A wide DAG for the chaos test and the UI demo: 12 tasks in parallel, one that fails
twice before succeeding, and a final check that every task's effect was recorded once."""

import random
import time

from dagsched.dag import DAG

WIDTH = 12
dag = DAG("chaos_demo", max_active_runs=3, description="12 parallel tasks, a flaky one, and an exactly-once check")


@dag.task(retries=0, timeout=30)
def start(ctx):
    print(f"run {ctx.run_id} starting at logical date {ctx.logical_date}")


def make_work(i: int):
    def work(ctx):
        seconds = random.uniform(1, 4)
        print(f"work {i}: try {ctx.try_number}, sleeping {seconds:.1f}s")
        time.sleep(seconds)
        first = ctx.record_effect({"i": i, "try": ctx.try_number})
        print("effect recorded" if first else "effect already recorded by an earlier attempt")

    work.__name__ = f"work_{i:02d}"
    return work


works = [dag.task(make_work(i), upstream=[start], retries=10, retry_delay=1, timeout=30) for i in range(WIDTH)]


@dag.task(upstream=works, retries=4, retry_delay=1, timeout=30)
def flaky(ctx):
    if ctx.try_number < 3:
        raise RuntimeError(f"simulated failure on try {ctx.try_number}")
    print(f"succeeded on try {ctx.try_number}")


@dag.task(upstream=[flaky], retries=0, timeout=30)
def summary(ctx):
    import asyncio

    from dagsched.db import connect

    async def count():
        conn = await connect(ctx.database_url)
        n = await conn.fetchval(
            """SELECT count(*) FROM task_effects e JOIN task_instances ti ON ti.id = e.ti_id
               WHERE ti.run_id = $1""",
            ctx.run_id,
        )
        await conn.close()
        return n

    n = asyncio.run(count())
    print(f"{n} effects recorded for {WIDTH} work tasks")
    assert n == WIDTH, f"expected exactly {WIDTH} effects, got {n}"
