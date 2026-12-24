"""Web UI and JSON API.

uvicorn dagsched.web.app:app --port 8002
"""

from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from fastapi.templating import Jinja2Templates
from markupsafe import Markup

from dagsched import store
from dagsched.config import Settings
from dagsched.db import create_pool, migrate
from dagsched.web.graph import COLORS, svg

TEMPLATES = Jinja2Templates(directory=Path(__file__).parent / "templates")  # autoescape is on for .html


def _ago(ts: datetime | None, now: datetime) -> str:
    if ts is None:
        return ""
    s = (now - ts).total_seconds()
    return f"{s:.0f}s ago" if s < 90 else f"{s / 60:.0f}m ago" if s < 5400 else f"{s / 3600:.1f}h ago"


def _took(a: datetime | None, b: datetime | None) -> str:
    if not a or not b:
        return ""
    s = (b - a).total_seconds()
    return f"{s:.1f}s" if s < 120 else f"{s / 60:.1f}m"


TEMPLATES.env.globals.update(colors=COLORS, took=_took)


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.pool = await create_pool(settings.database_url)
        await migrate(app.state.pool)
        yield
        await app.state.pool.close()

    app = FastAPI(title="DAG Scheduler", lifespan=lifespan)

    def pool(request: Request):
        return request.app.state.pool

    async def now(request: Request) -> datetime:
        return await pool(request).fetchval("SELECT now()")

    # ---- pages ----------------------------------------------------------------------

    @app.get("/", response_class=HTMLResponse)
    async def home(request: Request):
        p = pool(request)
        dags = await p.fetch("SELECT * FROM dags ORDER BY name")
        runs = await p.fetch(
            """SELECT * FROM (SELECT r.*, row_number() OVER (PARTITION BY dag_name ORDER BY logical_date DESC) AS n
               FROM dag_runs r) x WHERE n <= 15 ORDER BY logical_date"""
        )
        by_dag: dict[str, list] = {}
        for r in runs:
            by_dag.setdefault(r["dag_name"], []).append(r)
        return TEMPLATES.TemplateResponse(
            request, "home.html", {"dags": dags, "runs": by_dag, "now": await now(request), "ago": _ago}
        )

    @app.get("/dags/{name}", response_class=HTMLResponse)
    async def dag_page(request: Request, name: str):
        p = pool(request)
        dag = await p.fetchrow("SELECT * FROM dags WHERE name = $1", name)
        if not dag:
            raise HTTPException(404, "no such DAG")
        runs = await p.fetch(
            """SELECT r.*, count(*) FILTER (WHERE ti.state = 'success') AS ok, count(ti.id) AS total
               FROM dag_runs r LEFT JOIN task_instances ti ON ti.run_id = r.id
               WHERE r.dag_name = $1 GROUP BY r.id ORDER BY r.logical_date DESC LIMIT 50""",
            name,
        )
        latest = {}
        if runs:
            latest = {
                r["task_id"]: r["state"]
                for r in await p.fetch("SELECT task_id, state FROM task_instances WHERE run_id = $1", runs[0]["id"])
            }
        return TEMPLATES.TemplateResponse(
            request,
            "dag.html",
            {
                "dag": dag,
                "runs": runs,
                "graph": Markup(svg(dag["tasks"], latest)),
                "now": await now(request),
                "ago": _ago,
            },
        )

    @app.get("/runs/{run_id}", response_class=HTMLResponse)
    async def run_page(request: Request, run_id: int):
        p = pool(request)
        run = await p.fetchrow(
            "SELECT r.*, d.tasks FROM dag_runs r JOIN dags d ON d.name = r.dag_name WHERE r.id = $1", run_id
        )
        if not run:
            raise HTTPException(404, "no such run")
        tis = await p.fetch(
            """SELECT ti.*, w.name AS worker FROM task_instances ti LEFT JOIN workers w ON w.id = ti.worker_id
               WHERE run_id = $1 ORDER BY id""",
            run_id,
        )
        attempts = await p.fetch(
            """SELECT a.*, w.name AS worker, ti.task_id FROM task_attempts a
               JOIN task_instances ti ON ti.id = a.ti_id JOIN workers w ON w.id = a.worker_id
               WHERE ti.run_id = $1 ORDER BY a.started_at""",
            run_id,
        )
        by_task: dict[str, list] = {}
        for a in attempts:
            by_task.setdefault(a["task_id"], []).append(a)
        states = {t["task_id"]: t["state"] for t in tis}
        order = {t["id"]: (t["level"], i) for i, t in enumerate(run["tasks"])}
        return TEMPLATES.TemplateResponse(
            request,
            "run.html",
            {
                "run": run,
                "tis": sorted(tis, key=lambda t: order.get(t["task_id"], (99, 0))),
                "attempts": by_task,
                "graph": Markup(svg(run["tasks"], states)),
                "now": await now(request),
                "ago": _ago,
                "live": run["state"] in ("queued", "running"),
            },
        )

    @app.get("/workers", response_class=HTMLResponse)
    async def workers_page(request: Request):
        rows = await pool(request).fetch(
            """SELECT w.*, now() - w.last_heartbeat AS silent,
                      (SELECT string_agg(r.dag_name || '.' || ti.task_id, ', ')
                       FROM task_instances ti JOIN dag_runs r ON r.id = ti.run_id
                       WHERE ti.worker_id = w.id AND ti.state = 'running') AS doing,
                      (SELECT count(*) FROM task_attempts a WHERE a.worker_id = w.id AND a.state = 'success') AS done
               FROM workers w ORDER BY w.stopped_at IS NOT NULL, w.id DESC LIMIT 60"""
        )
        dead_after = settings.worker_dead_after_seconds
        return TEMPLATES.TemplateResponse(
            request,
            "workers.html",
            {
                "workers": rows,
                "dead_after": dead_after,
                "demo": settings.demo_enabled,
                "now": await now(request),
                "ago": _ago,
            },
        )

    # ---- actions ----------------------------------------------------------------------

    @app.post("/dags/{name}/trigger")
    async def trigger(request: Request, name: str):
        async with pool(request).acquire() as c:
            if not await c.fetchval("SELECT 1 FROM dags WHERE name = $1", name):
                raise HTTPException(404, "no such DAG")
            run_id = await store.trigger_run(c, name)
        return RedirectResponse(f"/runs/{run_id}", status_code=303)

    @app.post("/dags/{name}/pause")
    async def toggle_pause(request: Request, name: str):
        done = await pool(request).fetchval("UPDATE dags SET paused = NOT paused WHERE name = $1 RETURNING true", name)
        if not done:
            raise HTTPException(404, "no such DAG")
        return RedirectResponse("/", status_code=303)

    @app.post("/workers/{worker_id}/kill")
    async def kill_worker(request: Request, worker_id: int):
        """Demo only: the worker SIGKILLs itself on its next heartbeat, like a crash."""
        if not settings.demo_enabled:
            raise HTTPException(404, "demo actions are off; start the web app with DEMO_ENABLED=1")
        await pool(request).execute(
            "UPDATE workers SET kill_requested = true WHERE id = $1 AND stopped_at IS NULL", worker_id
        )
        return RedirectResponse("/workers", status_code=303)

    # ---- JSON API -----------------------------------------------------------------------

    @app.get("/api/runs/{run_id}")
    async def run_json(request: Request, run_id: int):
        p = pool(request)
        run = await p.fetchrow("SELECT * FROM dag_runs WHERE id = $1", run_id)
        if not run:
            raise HTTPException(404, "no such run")
        tis = await p.fetch(
            "SELECT task_id, state, try_number, max_tries FROM task_instances WHERE run_id = $1 ORDER BY id", run_id
        )
        return {**dict(run), "tasks": [dict(t) for t in tis]}

    @app.get("/health")
    async def health(request: Request):
        await pool(request).fetchval("SELECT 1")
        return {"ok": True}

    return app


app = create_app()
