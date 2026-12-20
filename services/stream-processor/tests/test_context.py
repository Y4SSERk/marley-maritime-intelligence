"""Context refresh without PostgreSQL: each loader parses its rows, intervals are honoured, and an outage
keeps the last good cache."""

from datetime import UTC, datetime, timedelta

import psycopg

from stream_processor.context import Context

T0 = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)


class ScriptedContext(Context):
    """Answers each query from the table it reads; `down` simulates a database outage."""

    def __init__(self) -> None:
        super().__init__("", static_refresh_s=30, slow_refresh_s=600)
        self.down = False
        self.calls: list[str] = []
        self.static_rows = [(257_000_001, 70, 120.0, 6.5, "BERGEN", T0 + timedelta(hours=3), T0)]
        self.tables = {
            "ref.ports": [("NOBGO", 60.395, 5.32, 2.0, ["BERGEN", "NOBGO"]), ("NOOSL", 59.9, 10.7, 2.0, ["OSLO"])],
            "ref.fairways": [],
            "ref.anchorages": [],
            "serving.weather_latest": [("SN1", 60.38, 5.33, "wind_speed", 12.0),
                                       ("SN1", 60.38, 5.33, "max(wind_speed_of_gust PT1H)", 18.0)],
            "serving.port_arrivals": [("NOBGO", 42)],
        }  # fmt: skip

    def _query(self, sql: str, params: dict | None = None) -> list[tuple]:
        if self.down:
            raise psycopg.OperationalError("connection refused")
        table = sql.split(" FROM ")[1].split()[0]
        self.calls.append(table)
        if table == "serving.vessel_static":
            return [r for r in self.static_rows if r[6] > params["since"]]
        return self.tables[table]


def test_refresh_loads_every_part() -> None:
    context = ScriptedContext()
    context.refresh(now=1000.0)
    assert set(context.ports) == {"NOBGO", "NOOSL"}
    assert context.port_for("BERGEN").port_id == "NOBGO"
    assert context.port_for("NOWHERE") is None
    assert context.static[257_000_001].ais_eta_ms == int((T0 + timedelta(hours=3)).timestamp() * 1000)
    assert context.weather_near(60.4, 5.3) == {"wind_speed": 12.0, "wind_gust": 18.0}
    assert context.weather_near(70.0, 25.0) == {}  # no station within range
    assert context.arrivals_7d == {"NOBGO": 42}
    assert context.fairway_nm(60.4, 5.3) is None and context.port_anchorages == {}


def test_static_is_incremental_and_intervals_are_honoured() -> None:
    context = ScriptedContext()
    context.refresh(now=1000.0)
    context.calls.clear()
    context.refresh(now=1010.0)
    assert context.calls == []  # nothing due yet
    context.static_rows.append((257_000_002, 60, 90.0, 4.0, "OSLO", None, T0 + timedelta(minutes=1)))
    context.refresh(now=1031.0)
    assert context.calls == ["serving.vessel_static"]  # only the fast part
    assert set(context.static) == {257_000_001, 257_000_002}
    assert context.static[257_000_002].ais_eta_ms is None


def test_outage_keeps_the_cache() -> None:
    context = ScriptedContext()
    context.refresh(now=1000.0)
    context.down = True
    context.refresh(now=5000.0)
    assert context.port_for("OSLO").port_id == "NOOSL" and len(context.static) == 1
    context.down = False
    context.refresh(now=5001.0)  # retried at once: the failed refresh did not count as done
    assert "ref.ports" in context.calls[-6:]
