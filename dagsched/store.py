"""Every database operation of the scheduler and workers. Section numbers refer to KNOWLEDGE.md."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime

import asyncpg
from croniter import croniter

from dagsched.dag import DAG, backoff

TERMINAL = ("success", "failed", "upstream_failed")
QUEUE_CHANNEL = "task_queued"


# ---- DAG definitions and runs ------------------------------------------------------


async def sync_dags(conn: asyncpg.Connection, dags: dict[str, DAG]) -> None:
    """Store each DAG's settings. 'paused' is left alone: it's set from the UI."""
    for d in dags.values():
        await conn.execute(
            """INSERT INTO dags(name, schedule, max_active_runs, tasks, description)
               VALUES ($1, $2, $3, $4, $5)
               ON CONFLICT (name) DO UPDATE SET schedule = $2, max_active_runs = $3, tasks = $4,
                   description = $5, updated_at = now()
               WHERE (dags.schedule, dags.max_active_runs, dags.tasks, dags.description)
                     IS DISTINCT FROM ($2, $3, $4, $5)""",
            d.name,
            d.schedule,
            d.max_active_runs,
            d.spec(),
            d.description,
        )


async def create_scheduled_runs(conn: asyncpg.Connection, now: datetime) -> list[int]:
    """For each scheduled DAG, create a run for the latest time it was due (no catch-up).
    The unique (dag_name, logical_date) makes repeating this harmless (section 10)."""
    created = []
    for d in await conn.fetch("SELECT name, schedule, created_at FROM dags WHERE schedule IS NOT NULL AND NOT paused"):
        due = croniter(d["schedule"], now).get_prev(datetime)
        if due < d["created_at"]:
            continue  # the DAG didn't exist yet at that time
        run_id = await conn.fetchval(
            """INSERT INTO dag_runs(dag_name, logical_date, trigger) VALUES ($1, $2, 'schedule')
               ON CONFLICT (dag_name, logical_date) DO NOTHING RETURNING id""",
            d["name"],
            due,
        )
        if run_id:
            created.append(run_id)
    return created


async def trigger_run(conn: asyncpg.Connection, dag_name: str, logical_date: datetime | None = None) -> int | None:
    return await conn.fetchval(
        """INSERT INTO dag_runs(dag_name, logical_date, trigger) VALUES ($1, $2, 'manual')
           ON CONFLICT (dag_name, logical_date) DO NOTHING RETURNING id""",
        dag_name,
        logical_date or datetime.now(UTC),
    )


async def start_queued_runs(conn: asyncpg.Connection) -> int:
    """Start queued runs while each DAG is under max_active_runs, creating their task instances."""
    started = 0
    for d in await conn.fetch("SELECT DISTINCT dag_name FROM dag_runs WHERE state = 'queued'"):
        async with conn.transaction():
            # Lock the DAG row so two passes can't both decide there's room.
            dag = await conn.fetchrow("SELECT * FROM dags WHERE name = $1 FOR UPDATE", d["dag_name"])
            active = await conn.fetchval(
                "SELECT count(*) FROM dag_runs WHERE dag_name = $1 AND state = 'running'", dag["name"]
            )
            room = dag["max_active_runs"] - active
            if room <= 0:
                continue
            runs = await conn.fetch(
                """SELECT id FROM dag_runs WHERE dag_name = $1 AND state = 'queued'
                   ORDER BY logical_date LIMIT $2""",
                dag["name"],
                room,
            )
            for r in runs:
                await conn.execute("UPDATE dag_runs SET state = 'running', started_at = now() WHERE id = $1", r["id"])
                await conn.executemany(
                    """INSERT INTO task_instances(run_id, task_id, state, max_tries, priority)
                       VALUES ($1, $2, $3, $4, $5)""",
                    [
                        (r["id"], t["id"], "pending" if t["upstream"] else "queued", t["retries"] + 1, t["priority"])
                        for t in dag["tasks"]
                    ],
                )
                started += 1
            if runs:
                await conn.execute(f"NOTIFY {QUEUE_CHANNEL}")
    return started


async def resolve_dependencies(conn: asyncpg.Connection) -> tuple[int, int]:
    """Pending tasks whose upstreams all succeeded become queued; any upstream that failed
    makes them upstream_failed. Returns (queued, upstream_failed)."""
    rows = await conn.fetch(
        """SELECT ti.id, ti.run_id, ti.task_id, ti.state, d.tasks
           FROM task_instances ti JOIN dag_runs r ON r.id = ti.run_id JOIN dags d ON d.name = r.dag_name
           WHERE r.state = 'running'"""
    )
    by_run: dict[int, dict[str, asyncpg.Record]] = {}
    specs: dict[int, dict[str, dict]] = {}
    for row in rows:
        by_run.setdefault(row["run_id"], {})[row["task_id"]] = row
        specs.setdefault(row["run_id"], {t["id"]: t for t in row["tasks"]})
    to_queue, to_fail = [], []
    # Repeat until nothing changes, so failure flows down a whole chain in one pass.
    changed = True
    states = {run: {tid: r["state"] for tid, r in tis.items()} for run, tis in by_run.items()}
    while changed:
        changed = False
        for run, tis in states.items():
            for tid, st in tis.items():
                if st != "pending":
                    continue
                ups = [tis[u] for u in specs[run][tid]["upstream"]]
                if any(u in ("failed", "upstream_failed") for u in ups):
                    tis[tid] = "upstream_failed"
                    to_fail.append(by_run[run][tid]["id"])
                    changed = True
                elif all(u == "success" for u in ups):
                    tis[tid] = "queued"
                    to_queue.append(by_run[run][tid]["id"])
                    changed = True
    if to_queue:
        await conn.execute(
            "UPDATE task_instances SET state = 'queued', next_try_at = now() WHERE id = ANY($1) AND state = 'pending'",
            to_queue,
        )
        await conn.execute(f"NOTIFY {QUEUE_CHANNEL}")
    if to_fail:
        await conn.execute(
            """UPDATE task_instances SET state = 'upstream_failed', ended_at = now()
               WHERE id = ANY($1) AND state = 'pending'""",
            to_fail,
        )
    return len(to_queue), len(to_fail)


async def finish_runs(conn: asyncpg.Connection) -> int:
    """A running run whose tasks are all finished is success (all succeeded) or failed."""
    return int(
        (
            await conn.execute(
                """UPDATE dag_runs r SET ended_at = now(),
               state = CASE WHEN all_ok THEN 'success' ELSE 'failed' END
           FROM (SELECT run_id, bool_and(state = 'success') AS all_ok, bool_and(state = ANY($1)) AS done
                 FROM task_instances GROUP BY run_id) t
           WHERE r.id = t.run_id AND r.state = 'running' AND t.done""",
                list(TERMINAL),
            )
        ).split()[-1]
    )


# ---- leases: claiming, heartbeats, fenced completion ----------------------------------


@dataclass
class Claimed:
    ti_id: int
    run_id: int
    dag_name: str
    task_id: str
    try_number: int
    logical_date: datetime
    spec: dict

    @property
    def idempotency_key(self) -> str:
        return f"{self.dag_name}:{self.logical_date.isoformat()}:{self.task_id}"


async def claim(conn: asyncpg.Connection, worker_id: int, lease_seconds: float) -> Claimed | None:
    """Take the next ready task. SKIP LOCKED lets many workers do this at once without two
    getting the same task or waiting on each other (section 4). try_number goes up by one:
    it's the fencing token for this attempt (section 6)."""
    async with conn.transaction():
        row = await conn.fetchrow(
            """UPDATE task_instances ti
               SET state = 'running', worker_id = $1, try_number = try_number + 1,
                   lease_expires_at = now() + make_interval(secs => $2),
                   started_at = coalesce(started_at, now())
               WHERE id = (
                   SELECT id FROM task_instances
                   WHERE state = 'queued' AND next_try_at <= now()
                   ORDER BY priority DESC, id
                   FOR UPDATE SKIP LOCKED
                   LIMIT 1)
               RETURNING id, run_id, task_id, try_number""",
            worker_id,
            lease_seconds,
        )
        if row is None:
            return None
        await conn.execute(
            "INSERT INTO task_attempts(ti_id, try_number, worker_id) VALUES ($1, $2, $3)",
            row["id"],
            row["try_number"],
            worker_id,
        )
        run = await conn.fetchrow(
            """SELECT r.dag_name, r.logical_date, d.tasks FROM dag_runs r JOIN dags d ON d.name = r.dag_name
               WHERE r.id = $1""",
            row["run_id"],
        )
    spec = next(t for t in run["tasks"] if t["id"] == row["task_id"])
    return Claimed(
        row["id"], row["run_id"], run["dag_name"], row["task_id"], row["try_number"], run["logical_date"], spec
    )


async def heartbeat(conn: asyncpg.Connection, c: Claimed, worker_id: int, lease_seconds: float) -> bool:
    """Extend the lease. False means this worker no longer owns the attempt (fenced)."""
    return (
        await conn.fetchval(
            """UPDATE task_instances SET lease_expires_at = now() + make_interval(secs => $4)
           WHERE id = $1 AND worker_id = $2 AND try_number = $3 AND state = 'running'
           RETURNING true""",
            c.ti_id,
            worker_id,
            c.try_number,
            lease_seconds,
        )
        is True
    )


async def _close_attempt(conn, ti_id: int, try_number: int, state: str, error: str | None, log: str | None) -> None:
    await conn.execute(
        """UPDATE task_attempts SET state = $3, ended_at = now(), error = $4, log = coalesce($5, log)
           WHERE ti_id = $1 AND try_number = $2 AND state = 'running'""",
        ti_id,
        try_number,
        state,
        error,
        log,
    )


async def _fail_or_retry(conn, ti_id: int, try_number: int, max_tries: int, spec: dict) -> str:
    if try_number < max_tries:
        wait = backoff(spec["retry_delay"], spec["max_retry_delay"], try_number)
        await conn.execute(
            """UPDATE task_instances SET state = 'queued', worker_id = NULL, lease_expires_at = NULL,
                   next_try_at = now() + make_interval(secs => $2) WHERE id = $1""",
            ti_id,
            wait,
        )
        return "queued"
    await conn.execute(
        """UPDATE task_instances SET state = 'failed', worker_id = NULL, lease_expires_at = NULL, ended_at = now()
           WHERE id = $1""",
        ti_id,
    )
    return "failed"


async def finish(
    conn: asyncpg.Connection,
    c: Claimed,
    worker_id: int,
    ok: bool,
    attempt_state: str,
    error: str | None = None,
    log: str | None = None,
) -> str | None:
    """Record the attempt's result, only if this worker still owns this exact attempt.
    Returns the task's new state, or None if the write was fenced off (section 6)."""
    async with conn.transaction():
        row = await conn.fetchrow(
            """SELECT max_tries FROM task_instances
               WHERE id = $1 AND worker_id = $2 AND try_number = $3 AND state = 'running' FOR UPDATE""",
            c.ti_id,
            worker_id,
            c.try_number,
        )
        if row is None:
            return None
        await _close_attempt(conn, c.ti_id, c.try_number, attempt_state, error, log)
        if ok:
            await conn.execute(
                """UPDATE task_instances SET state = 'success', lease_expires_at = NULL, ended_at = now()
                   WHERE id = $1""",
                c.ti_id,
            )
            return "success"
        return await _fail_or_retry(conn, c.ti_id, c.try_number, row["max_tries"], c.spec)


async def reap_expired_leases(conn: asyncpg.Connection) -> list[tuple[int, str]]:
    """Running tasks whose lease ran out: their worker is dead, frozen or cut off (section 5).
    The attempt is marked lost; the task retries or fails. Returns (ti_id, new state)."""
    out = []
    async with conn.transaction():
        rows = await conn.fetch(
            """SELECT ti.id, ti.try_number, ti.max_tries, ti.task_id, d.tasks
               FROM task_instances ti JOIN dag_runs r ON r.id = ti.run_id JOIN dags d ON d.name = r.dag_name
               WHERE ti.state = 'running' AND ti.lease_expires_at < now()
               FOR UPDATE OF ti SKIP LOCKED"""
        )
        for r in rows:
            spec = next(t for t in r["tasks"] if t["id"] == r["task_id"])
            await _close_attempt(conn, r["id"], r["try_number"], "lost", "worker lost: lease expired", None)
            out.append((r["id"], await _fail_or_retry(conn, r["id"], r["try_number"], r["max_tries"], spec)))
    if any(s == "queued" for _, s in out):
        await conn.execute(f"NOTIFY {QUEUE_CHANNEL}")
    return out


# ---- workers --------------------------------------------------------------------------


async def register_worker(conn: asyncpg.Connection, name: str, hostname: str, pid: int) -> int:
    return await conn.fetchval(
        "INSERT INTO workers(name, hostname, pid) VALUES ($1, $2, $3) RETURNING id", name, hostname, pid
    )


async def worker_heartbeat(conn: asyncpg.Connection, worker_id: int) -> bool:
    """Returns True if a kill was requested (demo)."""
    return (
        await conn.fetchval(
            "UPDATE workers SET last_heartbeat = now() WHERE id = $1 RETURNING kill_requested", worker_id
        )
        is True
    )


async def stop_worker(conn: asyncpg.Connection, worker_id: int) -> None:
    await conn.execute("UPDATE workers SET stopped_at = now() WHERE id = $1", worker_id)


async def record_effect(conn: asyncpg.Connection, key: str, ti_id: int, try_number: int, payload: dict) -> bool:
    """Record a task's effect once per idempotency key (section 7). True if this call recorded it."""
    return (
        await conn.fetchval(
            """INSERT INTO task_effects(idempotency_key, ti_id, try_number, payload) VALUES ($1, $2, $3, $4)
           ON CONFLICT (idempotency_key) DO NOTHING RETURNING true""",
            key,
            ti_id,
            try_number,
            payload,
        )
        is True
    )
