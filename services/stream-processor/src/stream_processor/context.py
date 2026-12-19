"""What scoring needs besides the position, read from PostgreSQL and cached in memory.

  static     serving.vessel_static (Kafka Connect): destination, AIS ETA, type, length, draught
  ports      ref.ports: centre, radius, aliases for matching the crew-typed destination
  waters     ref.fairways and ref.anchorages (Kystinfo): fairway distance, anchorages near each port
  weather    serving.weather_latest: per Frost station, observations younger than WEATHER_MAX_AGE_H
  arrivals   serving.port_arrivals (Gold): arrivals per port in the 7 days before today

Each part refreshes on its own interval from the processing loop (no extra thread). Static data
is read incrementally (updated_at watermark). A database outage keeps the last good cache.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import psycopg

from ml import features as fx
from transform import marine, rules

log = logging.getLogger("stream_processor.context")

WEATHER_MAX_AGE_H = 3


@dataclass(frozen=True)
class Static:
    ship_type: int | None
    length: float | None
    draught: float | None
    destination: str | None
    ais_eta_ms: int | None


@dataclass(frozen=True)
class PortArea:
    port_id: str
    lat: float
    lon: float
    radius_nm: float


@dataclass(frozen=True)
class Station:
    lat: float
    lon: float
    values: dict[str, float]


def _ms(value: datetime | None) -> int | None:
    return int(value.timestamp() * 1000) if value else None


class Context:
    def __init__(self, conninfo: str, static_refresh_s: float = 30, slow_refresh_s: float = 600) -> None:
        self.conninfo = conninfo
        self.static_refresh_s = static_refresh_s
        self.slow_refresh_s = slow_refresh_s
        self.static: dict[int, Static] = {}
        self.ports: dict[str, PortArea] = {}
        self.aliases: dict[str, str] = {}
        self.stations: list[Station] = []
        self.arrivals_7d: dict[str, int] = {}
        self.fairways: marine.Fairways | None = None
        self.port_anchorages: dict[str, int] = {}
        self._static_since = datetime(1970, 1, 1, tzinfo=UTC)
        self._static_at = 0.0
        self._slow_at = 0.0
        self._destinations: dict[str | None, str | None] = {}
        self._conn: psycopg.Connection | None = None

    # ------------------------------------------------------------ lookups

    def port_for(self, destination: str | None) -> PortArea | None:
        if destination not in self._destinations:
            self._destinations[destination] = rules.match_destination(destination, self.aliases)
        port_id = self._destinations[destination]
        return self.ports.get(port_id) if port_id else None

    def fairway_nm(self, lat: float, lon: float) -> float | None:
        return self.fairways.distance_nm(lat, lon) if self.fairways else None

    def weather_near(self, lat: float, lon: float) -> dict[str, float]:
        best, best_nm = None, fx.MAX_STATION_NM
        for station in self.stations:
            nm = fx.haversine_nm(lat, lon, station.lat, station.lon)
            if nm <= best_nm:
                best, best_nm = station, nm
        return best.values if best else {}

    # ------------------------------------------------------------ refresh

    def refresh(self, now: float | None = None) -> None:
        now = time.monotonic() if now is None else now
        try:
            if now - self._slow_at >= self.slow_refresh_s:
                self._load_ports()
                self._load_waters()
                self._load_weather()
                self._load_arrivals()
                self._slow_at = now
            if now - self._static_at >= self.static_refresh_s:
                self._load_static()
                self._static_at = now
        except psycopg.Error as error:
            log.warning("PostgreSQL unavailable, keeping cached context: %s", error)
            self._close()

    def _query(self, sql: str, params: dict | None = None) -> list[tuple]:
        if self._conn is None or self._conn.closed:
            self._conn = psycopg.connect(self.conninfo, autocommit=True, connect_timeout=5)
        with self._conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall()

    def _close(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    def _load_static(self) -> None:
        rows = self._query(
            "SELECT mmsi, ship_type, length, draught, destination, ais_eta, updated_at FROM serving.vessel_static "
            "WHERE updated_at > %(since)s",
            {"since": self._static_since},
        )
        for mmsi, ship_type, length, draught, destination, ais_eta, updated_at in rows:
            self.static[mmsi] = Static(ship_type, length, draught, destination, _ms(ais_eta))
            self._static_since = max(self._static_since, updated_at)
        if rows:
            log.info("Static data: %d vessels (+%d)", len(self.static), len(rows))

    def _load_ports(self) -> None:
        rows = self._query("SELECT port_id, lat, lon, radius_nm, aliases FROM ref.ports")
        self.ports = {r[0]: PortArea(r[0], r[1], r[2], r[3]) for r in rows}
        self.aliases = {alias: r[0] for r in rows for alias in r[4]}
        self._destinations.clear()
        if not rows:
            log.warning("ref.ports is empty: run the marley_pipeline DAG; no destination can be matched")

    def _load_waters(self) -> None:
        fairways = [r[0] for r in self._query("SELECT geom FROM ref.fairways")]
        self.fairways = marine.Fairways(fairways) if fairways else None
        anchorages = marine.Anchorages(r[0] for r in self._query("SELECT geom FROM ref.anchorages"))
        self.port_anchorages = (
            {p.port_id: anchorages.count_near(p.lat, p.lon) for p in self.ports.values()} if len(anchorages) else {}
        )

    def _load_weather(self) -> None:
        since = datetime.now(UTC) - timedelta(hours=WEATHER_MAX_AGE_H)
        rows = self._query(
            "SELECT station_id, lat, lon, element, value FROM serving.weather_latest "
            "WHERE observed_at > %(since)s AND value IS NOT NULL AND element = ANY(%(elements)s)",
            {"since": since, "elements": list(fx.WEATHER_ELEMENTS)},
        )
        stations: dict[str, Station] = {}
        for station_id, lat, lon, element, value in rows:
            stations.setdefault(station_id, Station(lat, lon, {})).values[fx.WEATHER_ELEMENTS[element]] = value
        self.stations = list(stations.values())

    def _load_arrivals(self) -> None:
        rows = self._query(
            "SELECT port_id, count(*) FROM serving.port_arrivals "
            "WHERE arrived_at >= current_date - 7 AND arrived_at < current_date GROUP BY port_id"
        )
        self.arrivals_7d = dict(rows)
