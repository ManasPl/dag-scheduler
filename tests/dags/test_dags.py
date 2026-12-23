"""Small DAGs used by the tests."""

import time

from dagsched.dag import DAG

simple = DAG("simple")


@simple.task(retries=0, timeout=10)
def first(ctx):
    print(f"hello from {ctx.task} try {ctx.try_number}")
    ctx.record_effect({"task": "first"})


@simple.task(upstream=[first], retries=0, timeout=10)
def second(ctx):
    ctx.record_effect({"task": "second"})


simple.shell("shell_step", "echo shell says $IDEMPOTENCY_KEY", upstream=["second"], retries=0, timeout=10)


broken = DAG("broken")


@broken.task(retries=1, retry_delay=0.2, timeout=10)
def boom(ctx):
    raise RuntimeError(f"boom on try {ctx.try_number}")


@broken.task(upstream=[boom], retries=0)
def after_boom(ctx):
    pass


@broken.task(upstream=[after_boom], retries=0)
def two_after_boom(ctx):
    pass


slow = DAG("slow")


@slow.task(retries=0, timeout=1)
def too_slow(ctx):
    time.sleep(30)


wide = DAG("wide", max_active_runs=2)
WIDE = 10


def _make(i):
    def w(ctx):
        time.sleep(1.5)
        ctx.record_effect({"i": i})

    w.__name__ = f"w{i}"
    return w


for _i in range(WIDE):
    wide.task(_make(_i), retries=20, retry_delay=0.2, timeout=20)
