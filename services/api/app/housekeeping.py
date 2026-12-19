"""Keeps the speed-layer tables bounded while the API runs, with or without the batch profile.

Kafka Connect appends about 240k positions a day; the full history lives in Bronze, so serving keeps
POSITIONS_DAYS (vessel tracks, density map). Prediction history stays PREDICTIONS_DAYS: drift monitoring
needs 7 days of predictions plus 72 h for them to meet their actual arrival. Deletes are idempotent,
so several API replicas can run this side by side.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging

from psycopg_pool import AsyncConnectionPool

POSITIONS_DAYS = 3
PREDICTIONS_DAYS = 14
STATEMENTS = (
    f"DELETE FROM serving.ais_positions WHERE ts < now() - interval '{POSITIONS_DAYS} days'",
    f"DELETE FROM serving.eta_predictions_history WHERE predicted_at < now() - interval '{PREDICTIONS_DAYS} days'",
)
log = logging.getLogger("housekeeping")


async def prune(pool: AsyncConnectionPool) -> list[int]:
    """Rows deleted per statement."""
    deleted = []
    async with pool.connection() as conn:
        for statement in STATEMENTS:
            cursor = await conn.execute(statement)
            deleted.append(cursor.rowcount)
    return deleted


async def run(pool: AsyncConnectionPool, interval_s: float) -> None:
    await asyncio.sleep(60)  # let the pool and the database settle after a start
    while True:
        try:
            positions, predictions = await prune(pool)
            if positions or predictions:
                log.info("pruned %d positions and %d predictions", positions, predictions)
        except Exception:  # the database may be restarting: try again next round
            log.warning("pruning failed", exc_info=True)
        await asyncio.sleep(interval_s)


def start(pool: AsyncConnectionPool, interval_s: float) -> asyncio.Task[None]:
    return asyncio.create_task(run(pool, interval_s), name="housekeeping")


async def stop(task: asyncio.Task[None]) -> None:
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task
