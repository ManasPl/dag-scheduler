# Knowledge guide: DAG Scheduler

Every idea this project uses, explained from the start, with where it lives in the code. Read it in order the first time.

---

## 1. The problem a scheduler solves

A data team has jobs like "every morning at 7: download job postings from three sites, then rank them, then write a report". Running that from a cron line in a shell script breaks in the usual ways:

- **One step fails, and nobody retries it.** A website times out once, and the whole morning is lost.
- **Steps run in the wrong order,** or one runs before the data it needs exists.
- **The machine dies mid-job.** Nobody notices, and nothing restarts it.
- **A step runs twice** after a crash, and the report is written twice or the data is duplicated.
- **Nobody can see what happened:** which step failed, when, and with what error.

A scheduler like Airflow (used at Airbnb, Uber and most data teams) solves these. This project builds a small one to show *how*.

---

## 2. DAGs

A **DAG** is a *directed acyclic graph*: tasks (nodes) joined by arrows meaning "must finish before". "Acyclic" means no loops. A loop (A needs B, B needs A) could never start.

```
collect_greenhouse ─┐
collect_lever ──────┼──▶ rank ──▶ report
collect_ashby ──────┘
```

The three `collect` tasks don't depend on each other, so they run **in parallel** on different workers. `rank` waits until all three succeed.

**Cycle detection.** When a DAG is loaded, the code checks for loops with a depth-first search. It marks each task as "visiting" while exploring below it, and seeing a "visiting" task again means a loop. A DAG with a loop is rejected with a clear error instead of hanging forever.

**Topological order** is an order where every task comes after the tasks it depends on. The UI uses each task's *level* (the longest chain of dependencies leading to it) to lay the graph out in columns.

---

## 3. Runs and task instances

- A **DAG** is the definition: the recipe.
- A **DAG run** is one execution of it, for one **logical date**. "The run for 23 December 07:00" is one run.
- A **task instance** is one task inside one run. Each has a state:

```
pending ──(all upstream succeeded)──▶ queued ──(worker claims)──▶ running ──▶ success
   │                                     ▲                          │
   │                                     └──(failed, tries left)────┤
   └──(an upstream failed)──▶ upstream_failed          (no tries left)──▶ failed
```

Every attempt is also saved separately in `task_attempts`, with its worker, timings, error and log, so you can see that "try 1 failed with a timeout and try 2 succeeded on worker 3".

---

## 4. A queue in Postgres with SKIP LOCKED

Workers need to take tasks from a shared list without two workers taking the same one. The query:

```sql
UPDATE task_instances SET state = 'running', worker_id = $1, ...
WHERE id = (
    SELECT id FROM task_instances
    WHERE state = 'queued' AND next_try_at <= now()
    ORDER BY priority DESC, id
    FOR UPDATE SKIP LOCKED
    LIMIT 1
)
RETURNING ...
```

- `FOR UPDATE` locks the row it picks.
- `SKIP LOCKED` means "if another worker has already locked a row, skip it and take the next", instead of **waiting** for it.

So ten workers asking at once each get a *different* task, and nobody blocks. This is a standard, production-grade way to build a job queue in Postgres, used by job libraries such as Oban (Elixir) and Solid Queue (Rails).

**Why Postgres and not Redis or Kafka?** The task's state and the queue are the *same row*, changed in one transaction. Nothing can be "taken from the queue but not marked running". One less system to run, too.

---

## 5. Leases and heartbeats: noticing a dead worker

When a worker claims a task, it gets a **lease**: "this task is yours until `lease_expires_at`" (15 seconds). While the task runs, the worker **heartbeats** every 5 seconds, pushing the expiry forward.

If the worker process is killed, the machine loses power, or the network drops, the heartbeats stop. The scheduler's **reaper** finds running tasks whose lease has passed and treats that attempt as lost. The task goes back to `queued` (or to `failed` if it has no tries left), and another worker picks it up.

**Why not detect death directly?** From another machine you can't tell a dead worker from a slow or cut-off one. A lease turns that into a simple rule: no heartbeat, no ownership.

---

## 6. Fencing: stopping a "zombie" worker

Here's the dangerous case:

1. Worker A claims a task. Then it freezes, for example during a long garbage-collection pause or a network cut.
2. The lease expires, and worker B claims the task (try 2).
3. Worker A wakes up and tries to write "success" for try 1.

If A's write were allowed, it could overwrite B's real result. The fix is a **fencing token**: every claim increases `try_number`, and every write includes it:

```sql
UPDATE task_instances SET state = 'success'
WHERE id = $1 AND worker_id = $2 AND try_number = $3 AND state = 'running'
```

A's write names try 1, but the row is on try 2, so it changes 0 rows and A learns it lost the task. A's heartbeat fails the same way, and A then kills its own subprocess.

---

## 7. At-least-once execution and idempotency

Because of the case above, a task can **start** twice: A really did run it before freezing. No scheduler can promise a task *runs* exactly once. What you can promise is that its **effect** happens once. That's **idempotency**: doing something twice has the same result as doing it once.

Every task gets an **idempotency key**: `dag:logical_date:task`. Tasks use it to make their writes safe to repeat. For example, the report task writes to a file named by date, replacing it rather than appending. The demo tasks record their effect with:

```sql
INSERT INTO task_effects(idempotency_key, ...) VALUES (...) ON CONFLICT DO NOTHING
```

The chaos test checks that, after many killed workers and retries, each task has **exactly one** effect row.

---

## 8. Retries with exponential backoff

A failed task waits before trying again: `retry_delay × 2^(try − 1)`, capped at `max_retry_delay`. With a 10-second delay that's 10 s, 20 s, 40 s and so on.

- **Why wait?** If a website is down, retrying instantly hammers it and fails again.
- **Why grow the wait?** Short problems clear quickly, and long ones get breathing room.

---

## 9. Timeouts

Each task can have a `timeout`. The worker runs the task as a **separate process** and kills it, along with any processes it started, if it runs too long. A separate process is also a safety wall: a task that crashes or leaks memory can't take the worker down with it.

---

## 10. Scheduling with cron

A schedule like `0 7 * * *` means "at minute 0 of hour 7, every day". The `croniter` library turns that into concrete times.

Each pass, the scheduler finds the latest time a DAG was due and creates a run for it:

```sql
INSERT INTO dag_runs(dag_name, logical_date, ...) ... ON CONFLICT (dag_name, logical_date) DO NOTHING
```

The **unique constraint** makes this idempotent. Even if the scheduler crashes and repeats its pass, or two schedulers race, there's only ever one run per DAG per time.

**Catch-up** is off: if the scheduler was down for three days, it runs the latest missed time only, not all three.

---

## 11. Leader election with an advisory lock

You want a spare scheduler ready in case the main one dies, but two *active* schedulers would do every job twice. Postgres **advisory locks** are named locks that mean whatever your app decides.

- Each scheduler tries `pg_try_advisory_lock(<number>)` on a connection it keeps open.
- Only one gets it, the **leader**, and it does the work. The other waits and retries every 2 seconds.
- If the leader dies, its connection closes, Postgres releases the lock **automatically**, and the standby takes over within a couple of seconds.

---

## 12. Waking workers with LISTEN/NOTIFY

Workers could just ask Postgres "anything to do?" every second, which is called **polling**. That's simple, but it adds up to a second of delay before work starts, and it costs a query per worker per second even when idle.

Postgres has a built-in messaging feature:
- Each worker runs `LISTEN task_queued` on one connection.
- Whenever the scheduler queues tasks, it runs `NOTIFY task_queued`, and every listening worker wakes at once and tries to claim.

The worker still polls every second as a backup, because a notification sent while a worker was reconnecting is simply lost. NOTIFY carries no guarantee, so it's only a hint to look now. The `SKIP LOCKED` claim stays the real source of truth.

---

## 13. How a task actually runs

The worker starts each task as a **child process**:
- **Python tasks** run `python -m dagsched.runner`. It loads the DAG file and calls the function with a `Context`.
- **Shell tasks** run `/bin/sh -c "<command>"`.

The task's details reach the child in **environment variables**:
- `DAGSCHED_*`, with the DAG, task, run and try number.
- `IDEMPOTENCY_KEY`.

Exit code 0 means success, and anything else is a failure. Output is captured and saved with the attempt, keeping the last 64 KB.

Each child gets its **own process group** (`start_new_session=True`), so on a timeout the worker can kill the task *and* anything the task started, with one `killpg`.

**What happens to a task when its worker is SIGKILLed?** The child keeps running as an **orphan**, because it isn't in the worker's process group. It may even finish and record its effect after the scheduler has given the task to another worker. That is exactly the "ran twice" case from section 7. The chaos test does this deliberately, and the effect count proves nothing was doubled.

---

## 14. Running it

- **`python -m dagsched.cluster`** starts everything locally:
  - two schedulers (leader and standby);
  - three workers;
  - the web UI on port 8002.

  Any worker that dies is restarted after 5 seconds, as a new worker.
- **`docker compose --profile app up`** does the same in containers. Docker's `restart: always` brings killed workers back.
- **The web UI** shows:
  - every DAG and its recent runs;
  - a live graph of each run, coloured by task state;
  - every attempt with its log;
  - the workers, alive or dead.

  With `DEMO_ENABLED=1`, a **Kill** button sets `kill_requested` on a worker. On its next heartbeat that worker SIGKILLs itself, a real crash with no cleanup.

**Safety.** The UI has no login, so it's for a local machine or a private network. Task output is shown through Jinja's automatic HTML escaping, so a task that prints `<script>` can't run code in your browser. A test checks this.

---

## 15. Lessons from building it

**PID 1 in a container ignores its own signals.** The demo Kill button makes a worker SIGKILL itself. On a laptop that worked; in Docker the worker shrugged it off and kept running. The process a container starts is PID 1, and Linux won't deliver signals to PID 1 from inside the container unless it set up a handler, and SIGKILL can't have one. The fix is `init: true` in docker-compose: a tiny init process becomes PID 1 and the worker becomes an ordinary process. The same issue is why a container's PID 1 sometimes ignores Ctrl+C.

**Don't depend on startup order.** On a brand-new database, the workers started faster than the scheduler, found no tables and crashed. The restart policy hid it, because they came back 5 seconds later. Now every process runs the migrations on start, guarded by an advisory lock, so they're applied once whoever arrives first. A test starts a worker on an empty database.

**`docker compose kill` is not a crash.** Docker never restarts a container you stopped by hand, even with `restart: always`. Only a container that dies by itself is restarted. To demo recovery, the worker has to die on its own, which is what the Kill button does.

**Measure recovery, don't assume it.** The chaos test showed lost tasks restarting after a median of 14.9 seconds. That's the 15-second lease: a dead worker can't say it died, so nobody knows until its lease runs out. A shorter lease recovers faster but needs heartbeats more often, and is more likely to take tasks away from workers that are just slow. That trade-off is a design choice, now made with numbers.

---

## 16. Glossary

| Term | Meaning |
| --- | --- |
| DAG | Tasks plus "must run before" arrows, with no loops |
| DAG run | One execution of a DAG for one logical date |
| Task instance | One task within one run |
| Lease | Temporary ownership that expires unless renewed |
| Heartbeat | Periodic "I'm still alive" signal that renews a lease |
| Fencing token | A number that rises with each claim, so stale writers can be rejected |
| Idempotent | Doing it twice has the same effect as doing it once |
| At-least-once | Every task runs, but possibly more than once |
| Backoff | Waiting longer between each retry |
| Advisory lock | A Postgres lock with a meaning your app defines |
| Leader election | Choosing one active instance among several |
| LISTEN/NOTIFY | Postgres's built-in messages between connections |
| Orphan process | A child process whose parent died |
| Process group | A set of processes that can be signalled together |

---

## 17. Interview questions to practise

1. How does `FOR UPDATE SKIP LOCKED` let many workers share one queue table?
2. A worker dies mid-task. Walk through exactly how the task gets run again.
3. What is a fencing token, and what bug does it prevent?
4. Can a scheduler guarantee a task runs exactly once? What can it guarantee instead?
5. Why exponential backoff instead of retrying immediately?
6. How do you stop two schedulers from creating the same run twice?
7. How does the standby scheduler know the leader died?
8. Why run each task in its own process?
9. What does LISTEN/NOTIFY add, and why do workers still poll?
10. A worker is killed but its task process keeps running. What stops the task's effect from happening twice?
11. Why did SIGKILL not kill the worker inside Docker, and how did you fix it?
12. How would you make lost tasks recover faster, and what would it cost?
