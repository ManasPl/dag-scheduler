"""How DAGs are written (KNOWLEDGE.md section 2).

    dag = DAG("example", schedule="0 7 * * *")

    @dag.task(retries=2, timeout=60)
    def extract(ctx): ...

    @dag.task(upstream=[extract])
    def load(ctx): ...

    dag.shell("report", "python -m app.cli report", upstream=[load], cwd="/path")

A task is either a Python function (called with a Context) or a shell command.
Either way the worker runs it in a separate process (section 9).
"""

from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import dataclass, field

from croniter import croniter

NAME = re.compile(r"^[a-z][a-z0-9_]{0,99}$")


class DagError(ValueError):
    pass


@dataclass
class Task:
    id: str
    upstream: list[str] = field(default_factory=list)
    retries: int = 2
    retry_delay: float = 10.0  # seconds before the first retry; doubles each time
    max_retry_delay: float = 300.0
    timeout: float = 300.0
    priority: int = 0
    fn: Callable | None = None  # Python task
    command: str | None = None  # shell task
    cwd: str | None = None
    env: dict[str, str] = field(default_factory=dict)

    @property
    def max_tries(self) -> int:
        return self.retries + 1

    def spec(self) -> dict:
        """What gets stored in the dags table (no code, just settings)."""
        return {
            "id": self.id,
            "upstream": self.upstream,
            "retries": self.retries,
            "retry_delay": self.retry_delay,
            "max_retry_delay": self.max_retry_delay,
            "timeout": self.timeout,
            "priority": self.priority,
            "kind": "shell" if self.command else "python",
            "command": self.command,
            "cwd": self.cwd,
            "env": self.env,
        }


def backoff(retry_delay: float, max_retry_delay: float, failed_try: int) -> float:
    """Seconds to wait after try number `failed_try` fails: delay x 2^(try-1), capped (section 8)."""
    return min(max_retry_delay, retry_delay * 2 ** (failed_try - 1))


class DAG:
    def __init__(self, name: str, schedule: str | None = None, max_active_runs: int = 1, description: str = ""):
        if not NAME.match(name):
            raise DagError(f"bad DAG name {name!r}: use lowercase letters, digits and _")
        if schedule is not None and not croniter.is_valid(schedule):
            raise DagError(f"{name}: bad cron schedule {schedule!r}")
        if max_active_runs < 1:
            raise DagError(f"{name}: max_active_runs must be at least 1")
        self.name, self.schedule, self.max_active_runs, self.description = name, schedule, max_active_runs, description
        self.tasks: dict[str, Task] = {}

    def _add(self, t: Task) -> Task:
        if not NAME.match(t.id):
            raise DagError(f"{self.name}: bad task id {t.id!r}")
        if t.id in self.tasks:
            raise DagError(f"{self.name}: duplicate task {t.id!r}")
        if t.retries < 0 or t.timeout <= 0 or t.retry_delay < 0:
            raise DagError(f"{self.name}.{t.id}: retries >= 0, timeout > 0 and retry_delay >= 0 are required")
        self.tasks[t.id] = t
        return t

    @staticmethod
    def _ids(upstream) -> list[str]:
        return [u if isinstance(u, str) else u.__name__ if callable(u) else u.id for u in upstream or []]

    def task(self, fn: Callable | None = None, *, upstream=None, **opts):
        """Decorator for a Python task. The function's name is the task id."""

        def wrap(f: Callable) -> Callable:
            self._add(Task(id=f.__name__, upstream=self._ids(upstream), fn=f, **opts))
            return f

        return wrap(fn) if fn else wrap

    def shell(
        self,
        task_id: str,
        command: str,
        *,
        upstream=None,
        cwd: str | None = None,
        env: dict[str, str] | None = None,
        **opts,
    ) -> Task:
        return self._add(
            Task(id=task_id, upstream=self._ids(upstream), command=command, cwd=cwd, env=env or {}, **opts)
        )

    def validate(self) -> None:
        """Unknown upstreams and cycles are errors (depth-first search, section 2)."""
        if not self.tasks:
            raise DagError(f"{self.name}: no tasks")
        for t in self.tasks.values():
            for u in t.upstream:
                if u not in self.tasks:
                    raise DagError(f"{self.name}.{t.id}: unknown upstream task {u!r}")
        state: dict[str, str] = {}

        def visit(tid: str, path: list[str]) -> None:
            if state.get(tid) == "done":
                return
            if state.get(tid) == "visiting":
                cycle = path[path.index(tid) :] + [tid]
                raise DagError(f"{self.name}: cycle {' -> '.join(cycle)}")
            state[tid] = "visiting"
            for u in self.tasks[tid].upstream:
                visit(u, path + [tid])
            state[tid] = "done"

        for tid in self.tasks:
            visit(tid, [])

    def levels(self) -> dict[str, int]:
        """Longest chain of dependencies before each task: the column it's drawn in."""
        memo: dict[str, int] = {}

        def level(tid: str) -> int:
            if tid not in memo:
                ups = self.tasks[tid].upstream
                memo[tid] = 0 if not ups else 1 + max(level(u) for u in ups)
            return memo[tid]

        return {tid: level(tid) for tid in self.tasks}

    def spec(self) -> list[dict]:
        lv = self.levels()
        return [{**t.spec(), "level": lv[t.id]} for t in self.tasks.values()]
