"""FastAPI application: `uvicorn app.main:app`."""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from .config import get_settings
from .db import create_pool
from .routers import agent, health, live, ports, vessels, weather

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    pool = create_pool(settings)
    await pool.open(wait=False)  # start even if PostgreSQL is not ready yet; /health reports it
    app.state.settings = settings
    app.state.pool = pool
    try:
        yield
    finally:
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
    allow_headers=["*"],
)

for module in (health, vessels, ports, weather, live, agent):
    app.include_router(module.router)
