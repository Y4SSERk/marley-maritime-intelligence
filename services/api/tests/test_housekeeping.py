"""Serving-table pruning without a database: the statements and their order."""

from contextlib import asynccontextmanager

from app import housekeeping


class FakeCursor:
    def __init__(self, rowcount: int) -> None:
        self.rowcount = rowcount


class FakeConnection:
    def __init__(self) -> None:
        self.statements: list[str] = []

    async def execute(self, statement: str) -> FakeCursor:
        self.statements.append(statement)
        return FakeCursor(len(self.statements) * 10)


class FakePool:
    def __init__(self) -> None:
        self.conn = FakeConnection()

    @asynccontextmanager
    async def connection(self):
        yield self.conn


async def test_prune_deletes_old_positions_and_predictions() -> None:
    pool = FakePool()
    assert await housekeeping.prune(pool) == [10, 20]  # type: ignore[arg-type]
    positions, predictions = pool.conn.statements
    assert "serving.ais_positions" in positions and "interval '3 days'" in positions
    assert "serving.eta_predictions_history" in predictions and "interval '14 days'" in predictions
