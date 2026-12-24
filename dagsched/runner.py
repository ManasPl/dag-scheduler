"""Runs one Python task in its own process. The worker starts it with the task's
details in environment variables and reads its exit code: 0 means success."""

import asyncio
import inspect
import os
import sys
from dataclasses import dataclass

from dagsched import store
from dagsched.db import connect
from dagsched.registry import load_dags


@dataclass
class Context:
    """What a task function receives."""

    dag: str
    task: str
    run_id: int
    ti_id: int
    try_number: int
    logical_date: str
    idempotency_key: str
    database_url: str

    def record_effect(self, payload: dict | None = None) -> bool:
        """Record this task's effect at most once (KNOWLEDGE.md section 7). Returns True if
        this attempt recorded it, False if an earlier attempt already had."""

        async def go():
            conn = await connect(self.database_url)
            try:
                return await store.record_effect(conn, self.idempotency_key, self.ti_id, self.try_number, payload or {})
            finally:
                await conn.close()

        return asyncio.run(go())


def main() -> int:
    e = os.environ
    ctx = Context(
        dag=e["DAGSCHED_DAG"],
        task=e["DAGSCHED_TASK"],
        run_id=int(e["DAGSCHED_RUN_ID"]),
        ti_id=int(e["DAGSCHED_TI_ID"]),
        try_number=int(e["DAGSCHED_TRY"]),
        logical_date=e["DAGSCHED_LOGICAL_DATE"],
        idempotency_key=e["IDEMPOTENCY_KEY"],
        database_url=e["DAGSCHED_DATABASE_URL"],
    )
    task = load_dags(e["DAGSCHED_DAGS_FOLDER"])[ctx.dag].tasks[ctx.task]
    result = task.fn(ctx)
    if inspect.iscoroutine(result):
        asyncio.run(result)
    return 0


if __name__ == "__main__":
    sys.exit(main())
