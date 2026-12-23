import os
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


@dataclass(frozen=True)
class Settings:
    database_url: str = field(
        default_factory=lambda: _env("DATABASE_URL", "postgresql://sched:sched@localhost:5437/sched")
    )
    dags_folder: str = field(default_factory=lambda: _env("DAGS_FOLDER", str(ROOT / "dags")))

    # Leases (KNOWLEDGE.md section 5): a task is a worker's for lease_seconds, renewed
    # every heartbeat_seconds. Three missed heartbeats and the task is reclaimed.
    lease_seconds: float = field(default_factory=lambda: float(_env("LEASE_SECONDS", "15")))
    heartbeat_seconds: float = field(default_factory=lambda: float(_env("HEARTBEAT_SECONDS", "5")))

    scheduler_tick_seconds: float = 1.0
    dag_sync_seconds: float = 30.0
    worker_poll_seconds: float = 1.0  # fallback; workers are also woken by NOTIFY
    worker_dead_after_seconds: float = 20.0  # for the UI: no worker heartbeat this long = dead
    leader_lock_id: int = 727002  # advisory lock number for leader election (section 11)
    log_limit_bytes: int = 64_000  # keep the last 64 KB of each attempt's output

    demo_enabled: bool = field(default_factory=lambda: _env("DEMO_ENABLED", "0") == "1")
