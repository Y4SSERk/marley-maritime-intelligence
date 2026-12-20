"""FastAPI application: `uvicorn app.main:app`."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import JSONResponse
from psycopg_pool import PoolTimeout
from starlette.responses import Response
from starlette.staticfiles import StaticFiles
from starlette.types import Scope

from . import housekeeping
from .config import get_settings
from .db import create_pool
from .live import LiveFeed
from .queries import vessel_summaries
from .routers import agent, health, live, ports, traffic, vessels, weather
from .security import RateLimiter, SecurityHeaders

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    pool = create_pool(settings)
    await pool.open(wait=False)  # start even if PostgreSQL is not ready yet; /health reports it
    app.state.settings = settings
    app.state.pool = pool
    app.state.agent_limiter = RateLimiter(settings.agent_rate_per_min, settings.agent_burst)
    app.state.agent_slots = asyncio.Semaphore(settings.agent_max_concurrent)
    app.state.live = LiveFeed(
        lambda since: vessel_summaries(
            pool, max_age_min=settings.live_max_age_min, limit=settings.live_max_vessels, changed_since=since
        ),
        poll_interval_s=settings.live_poll_interval_s,
        max_age_min=settings.live_max_age_min,
    )
    pruning = housekeeping.start(pool, settings.prune_interval_s) if settings.prune_interval_s > 0 else None
    try:
        yield
    finally:
        if pruning:
            await housekeeping.stop(pruning)
        await app.state.live.stop()
        await pool.close()


app = FastAPI(
    title="MARLEY API",
    version="0.1.0",
    description="Live vessel positions, ETA predictions, port arrivals and weather for Norwegian waters.",
    lifespan=lifespan,
)
app.add_middleware(
    CORSMiddleware,
    allow_origins=get_settings().cors_origins,
    allow_methods=["GET", "POST"],
    allow_headers=["Content-Type"],
)

app.add_middleware(GZipMiddleware, minimum_size=1024)  # HTTP only; the WebSocket feed is not affected
app.add_middleware(SecurityHeaders)

for module in (health, vessels, ports, weather, traffic, live, agent):
    app.include_router(module.router)


@app.exception_handler(PoolTimeout)
async def database_unavailable(_request: Request, _error: PoolTimeout) -> JSONResponse:
    return JSONResponse({"detail": "The database is unavailable; try again shortly"}, status_code=503)


class WebApp(StaticFiles):
    """The React build (services/web). Hashed files under /assets are cached for good; index.html never."""

    async def get_response(self, path: str, scope: Scope) -> Response:
        response = await super().get_response(path, scope)
        immutable = path.startswith("assets/") and response.status_code == 200
        response.headers["Cache-Control"] = "public, max-age=31536000, immutable" if immutable else "no-cache"
        return response


# Mounted last, so every API route above wins. Absent when running the API alone (tests, `uvicorn` locally).
if Path(get_settings().web_dir).is_dir():
    app.mount("/", WebApp(directory=get_settings().web_dir, html=True), name="web")
