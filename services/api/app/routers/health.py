from __future__ import annotations

from fastapi import APIRouter
from fastapi.responses import JSONResponse

from ..db import Pool

router = APIRouter(tags=["health"])


@router.get("/health")
async def health(pool: Pool) -> JSONResponse:
    try:
        async with pool.connection(timeout=3) as conn:
            await conn.execute("SELECT 1")
    except Exception as exc:  # report, don't crash: used by Docker and Grafana checks
        return JSONResponse({"status": "degraded", "database": f"down: {type(exc).__name__}"}, status_code=503)
    return JSONResponse({"status": "ok", "database": "up"})
