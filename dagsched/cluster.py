"""Run the whole system locally: 2 schedulers (leader + standby), N workers and the web UI.

  python -m dagsched.cluster --workers 3          # UI on http://localhost:8002
  DEMO_ENABLED=1 python -m dagsched.cluster       # with "Kill" buttons on the Workers page

A worker that dies (killed from the UI, or `kill -9 <pid>`) is started again after a few
seconds as a new worker, like a container restart policy. Ctrl+C stops everything.
"""

import argparse
import os
import signal
import subprocess
import sys
import time

from dagsched.config import ROOT


def spawn(args: list[str]) -> subprocess.Popen:
    return subprocess.Popen([sys.executable, "-m", *args], cwd=ROOT, env=os.environ.copy())


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--workers", type=int, default=3)
    ap.add_argument("--slots", type=int, default=2, help="tasks each worker runs at once")
    ap.add_argument("--port", type=int, default=8002)
    ap.add_argument("--restart-after", type=float, default=5.0, help="seconds before a dead worker is restarted")
    a = ap.parse_args()

    procs = {
        "scheduler-a": spawn(["dagsched.scheduler"]),
        "scheduler-b": spawn(["dagsched.scheduler"]),
        "web": spawn(["uvicorn", "dagsched.web.app:app", "--port", str(a.port), "--log-level", "warning"]),
    }
    generation = {f"worker-{i}": 0 for i in range(1, a.workers + 1)}

    def start_worker(slot: str) -> None:
        generation[slot] += 1
        name = slot if generation[slot] == 1 else f"{slot}.{generation[slot]}"
        procs[slot] = spawn(["dagsched.worker", "--name", name, "--slots", str(a.slots)])

    for slot in generation:
        start_worker(slot)
    print(f"Running: 2 schedulers, {a.workers} workers, UI on http://localhost:{a.port}", flush=True)

    stopping = False

    def stop(*_):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    dead_since: dict[str, float] = {}
    while not stopping:
        for slot in generation:
            if procs[slot].poll() is not None:
                dead_since.setdefault(slot, time.monotonic())
                if time.monotonic() - dead_since[slot] >= a.restart_after:
                    print(f"{slot} died (exit {procs[slot].returncode}); starting a new worker", flush=True)
                    del dead_since[slot]
                    start_worker(slot)
        time.sleep(0.5)

    for p in procs.values():
        if p.poll() is None:
            p.terminate()
    for p in procs.values():
        try:
            p.wait(timeout=20)
        except subprocess.TimeoutExpired:
            p.kill()


if __name__ == "__main__":
    main()
