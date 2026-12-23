"""A worker: claims tasks, runs each in its own process, heartbeats, reports the result.

  python -m dagsched.worker --name worker-1 --slots 2

Section numbers refer to KNOWLEDGE.md.
"""

import argparse
import asyncio
import contextlib
import logging
import os
import signal
import socket
import sys

from dagsched import store
from dagsched.config import ROOT, Settings
from dagsched.db import connect, create_pool, migrate

log = logging.getLogger("worker")


class Worker:
    def __init__(self, settings: Settings, name: str, slots: int = 1):
        self.s, self.name, self.slots = settings, name, slots
        self.id: int | None = None
        self.pool = None
        self.wake = asyncio.Event()
        self.running: set[asyncio.Task] = set()

    async def start(self) -> None:
        self.pool = await create_pool(self.s.database_url, max_size=self.slots + 3)
        # Don't depend on the scheduler starting first: migrations are idempotent and
        # guarded by an advisory lock, so every process may apply them.
        await migrate(self.pool)
        async with self.pool.acquire() as conn:
            self.id = await store.register_worker(conn, self.name, socket.gethostname(), os.getpid())
        log.info("%s registered as worker %s", self.name, self.id)

    async def run(self, stop: asyncio.Event) -> None:
        if self.id is None:
            await self.start()
        listener = await connect(self.s.database_url)
        await listener.add_listener(store.QUEUE_CHANNEL, lambda *_: self.wake.set())
        beat = asyncio.create_task(self._worker_heartbeat(stop))
        try:
            while not stop.is_set():
                while len(self.running) < self.slots:
                    async with self.pool.acquire() as conn:
                        c = await store.claim(conn, self.id, self.s.lease_seconds)
                    if c is None:
                        break
                    t = asyncio.create_task(self._execute(c))
                    self.running.add(t)
                    t.add_done_callback(self.running.discard)
                self.wake.clear()
                # Sleep until NOTIFY says new work is queued, a slot frees up, or the poll interval passes.
                waiters = [asyncio.create_task(self.wake.wait()), asyncio.create_task(stop.wait())]
                if self.running:
                    waiters.append(asyncio.create_task(asyncio.wait(set(self.running))))
                _, pending = await asyncio.wait(
                    waiters, timeout=self.s.worker_poll_seconds, return_when=asyncio.FIRST_COMPLETED
                )
                for p in pending:
                    p.cancel()
            # Graceful stop: let running tasks finish.
            if self.running:
                await asyncio.gather(*self.running, return_exceptions=True)
        finally:
            beat.cancel()
            await listener.close()
            async with self.pool.acquire() as conn:
                await store.stop_worker(conn, self.id)
            await self.pool.close()

    async def _worker_heartbeat(self, stop: asyncio.Event) -> None:
        while not stop.is_set():
            try:
                async with self.pool.acquire() as conn:
                    if await store.worker_heartbeat(conn, self.id):
                        # Demo "kill a worker": die instantly like a crash. No cleanup runs and
                        # leases are left behind, so the reaper must recover the tasks. Task
                        # processes already started may keep running as orphans and finish:
                        # exactly the "ran twice" case idempotency keys exist for (section 7).
                        log.warning("kill requested: SIGKILL self")
                        os.kill(os.getpid(), signal.SIGKILL)
            except Exception:
                log.exception("worker heartbeat failed")
            await asyncio.sleep(self.s.heartbeat_seconds)

    def _command(self, c: store.Claimed) -> tuple[list[str], str | None]:
        if c.spec["kind"] == "shell":
            return ["/bin/sh", "-c", c.spec["command"]], c.spec.get("cwd")
        return [sys.executable, "-m", "dagsched.runner"], str(ROOT)

    async def _execute(self, c: store.Claimed) -> None:
        log.info("run %s.%s try %s (run %s)", c.dag_name, c.task_id, c.try_number, c.run_id)
        argv, cwd = self._command(c)
        env = {
            **os.environ,
            **c.spec.get("env", {}),
            "DAGSCHED_DATABASE_URL": self.s.database_url,
            "DAGSCHED_DAGS_FOLDER": self.s.dags_folder,
            "DAGSCHED_DAG": c.dag_name,
            "DAGSCHED_TASK": c.task_id,
            "DAGSCHED_RUN_ID": str(c.run_id),
            "DAGSCHED_TI_ID": str(c.ti_id),
            "DAGSCHED_TRY": str(c.try_number),
            "DAGSCHED_LOGICAL_DATE": c.logical_date.isoformat(),
            "IDEMPOTENCY_KEY": c.idempotency_key,
        }
        # Own process group, so a timeout or lost lease kills the task and anything it started (section 9).
        proc = await asyncio.create_subprocess_exec(
            *argv,
            cwd=cwd,
            env=env,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
            start_new_session=True,
        )
        output = bytearray()

        async def read_output():
            while chunk := await proc.stdout.read(8192):
                output.extend(chunk)
                if len(output) > self.s.log_limit_bytes * 2:
                    del output[: len(output) - self.s.log_limit_bytes]

        reader = asyncio.create_task(read_output())
        outcome = await self._supervise(c, proc)
        with contextlib.suppress(Exception):
            await asyncio.wait_for(reader, timeout=5)
        text = output[-self.s.log_limit_bytes :].decode("utf-8", "replace")

        if outcome == "lost":
            log.warning("%s.%s try %s: lease lost, result discarded", c.dag_name, c.task_id, c.try_number)
            return
        ok = outcome == "exit" and proc.returncode == 0
        attempt_state = "success" if ok else "timeout" if outcome == "timeout" else "failed"
        error = (
            None
            if ok
            else (f"timed out after {c.spec['timeout']}s" if outcome == "timeout" else f"exit code {proc.returncode}")
        )
        async with self.pool.acquire() as conn:
            new_state = await store.finish(conn, c, self.id, ok, attempt_state, error, text)
        if new_state is None:
            log.warning("%s.%s try %s: fenced off, another attempt owns it", c.dag_name, c.task_id, c.try_number)
        else:
            log.info("%s.%s try %s: %s -> task %s", c.dag_name, c.task_id, c.try_number, attempt_state, new_state)

    async def _supervise(self, c: store.Claimed, proc: asyncio.subprocess.Process) -> str:
        """Wait for the process while heartbeating. Returns 'exit', 'timeout' or 'lost'."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + float(c.spec["timeout"])
        while True:
            remaining = deadline - loop.time()
            if remaining <= 0:
                self._kill(proc)
                await proc.wait()
                return "timeout"
            try:
                await asyncio.wait_for(asyncio.shield(proc.wait()), timeout=min(self.s.heartbeat_seconds, remaining))
                return "exit"
            except TimeoutError:
                pass
            try:
                async with self.pool.acquire() as conn:
                    still_mine = await store.heartbeat(conn, c, self.id, self.s.lease_seconds)
            except Exception:
                log.exception("task heartbeat failed")
                continue  # the lease may still be valid; the next heartbeat will tell
            if not still_mine:
                self._kill(proc)  # someone else owns this attempt now: stop doing the work
                await proc.wait()
                return "lost"

    @staticmethod
    def _kill(proc: asyncio.subprocess.Process) -> None:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(proc.pid, signal.SIGKILL)


async def main(a: argparse.Namespace) -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    await Worker(Settings(), a.name, a.slots).run(stop)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    ap = argparse.ArgumentParser()
    ap.add_argument("--name", default=f"{socket.gethostname()}-{os.getpid()}")
    ap.add_argument("--slots", type=int, default=2, help="tasks this worker runs at the same time")
    asyncio.run(main(ap.parse_args()))
