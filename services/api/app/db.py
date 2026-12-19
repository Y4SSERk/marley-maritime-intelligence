"""PostgreSQL access: one async connection pool, plain SQL, rows as dicts."""

from __future__ import annotations

from typing import Annotated, Any

from fastapi import Depends, HTTPException, Request
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from .config import Settings

Row = dict[str, Any]
# Longest a request waits for a connection. Fails fast (503) when PostgreSQL is down instead of psycopg's 30 s.
POOL_TIMEOUT_S = 5.0


def create_pool(settings: Settings) -> AsyncConnectionPool:
    return AsyncConnectionPool(
        settings.conninfo,
        min_size=1,
        max_size=10,
        open=False,
        timeout=POOL_TIMEOUT_S,
        kwargs={"row_factory": dict_row, "autocommit": True},
    )


def get_pool(request: Request) -> AsyncConnectionPool:
    return request.app.state.pool


Pool = Annotated[AsyncConnectionPool, Depends(get_pool)]


async def fetch_all(pool: AsyncConnectionPool, query: str, params: dict[str, Any] | None = None) -> list[Row]:
    async with pool.connection() as conn:
        cursor = await conn.execute(query, params)  # type: ignore[arg-type]
        return await cursor.fetchall()  # type: ignore[return-value]


async def fetch_one(pool: AsyncConnectionPool, query: str, params: dict[str, Any] | None = None) -> Row | None:
    async with pool.connection() as conn:
        cursor = await conn.execute(query, params)  # type: ignore[arg-type]
        return await cursor.fetchone()  # type: ignore[return-value]


async def fetch_one_or_404(pool: AsyncConnectionPool, query: str, params: dict[str, Any], detail: str) -> Row:
    row = await fetch_one(pool, query, params)
    if row is None:
        raise HTTPException(status_code=404, detail=detail)
    return row
