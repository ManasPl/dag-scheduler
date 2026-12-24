from dataclasses import replace

from httpx import ASGITransport, AsyncClient

from dagsched import store
from dagsched.web.app import create_app
from tests.conftest import settings


async def client(**over):
    app = create_app(replace(settings(), **over))
    ctx = app.router.lifespan_context(app)
    await ctx.__aenter__()
    return app, ctx, AsyncClient(transport=ASGITransport(app=app), base_url="http://test")


async def test_pages_and_trigger(pool):
    app, ctx, c = await client()
    try:
        home = await c.get("/")
        assert home.status_code == 200 and "simple" in home.text and "broken" in home.text

        r = await c.post("/dags/simple/trigger")
        assert r.status_code == 303 and r.headers["location"].startswith("/runs/")
        run = await c.get(r.headers["location"])
        assert run.status_code == 200 and "<svg" in run.text and 'http-equiv="refresh"' in run.text

        page = await c.get("/dags/simple")
        assert "shell_step" in page.text
        assert (await c.get("/workers")).status_code == 200
        assert (await c.get("/dags/nope")).status_code == 404
        assert (await c.post("/dags/nope/trigger")).status_code == 404

        await c.post("/dags/simple/pause")
        assert await pool.fetchval("SELECT paused FROM dags WHERE name = 'simple'") is True
    finally:
        await c.aclose()
        await ctx.__aexit__(None, None, None)


async def test_log_output_is_escaped(pool):
    """Task output is shown in the page; it must never be able to inject HTML or script."""
    async with pool.acquire() as c:
        run = await store.trigger_run(c, "simple")
        await store.start_queued_runs(c)
        wid = await store.register_worker(c, "w", "h", 1)
        cl = await store.claim(c, wid, 30)
        await store.finish(c, cl, wid, False, "failed", "x", "<script>alert(1)</script>")
    app, ctx, cl = await client()
    try:
        page = (await cl.get(f"/runs/{run}")).text
        assert "<script>alert(1)</script>" not in page and "&lt;script&gt;alert(1)&lt;/script&gt;" in page
    finally:
        await cl.aclose()
        await ctx.__aexit__(None, None, None)


async def test_kill_button_only_in_demo_mode(pool):
    async with pool.acquire() as c:
        wid = await store.register_worker(c, "w", "h", 1)
    app, ctx, c = await client()
    try:
        assert (await c.post(f"/workers/{wid}/kill")).status_code == 404
        assert "Kill</button>" not in (await c.get("/workers")).text
    finally:
        await c.aclose()
        await ctx.__aexit__(None, None, None)
    app, ctx, c = await client(demo_enabled=True)
    try:
        assert (await c.post(f"/workers/{wid}/kill")).status_code == 303
        assert await pool.fetchval("SELECT kill_requested FROM workers WHERE id = $1", wid) is True
    finally:
        await c.aclose()
        await ctx.__aexit__(None, None, None)
