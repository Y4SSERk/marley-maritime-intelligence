"""Query -> answer: one or two MARLEY API calls and a fixed template. No LLM, so values are never invented.

Every call is recorded in ``sources`` and shown under the answer.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import httpx

from .parse import Ports, Query, fold

LIST_MAX = 8
NAV_STATUS = {
    0: "under way",
    1: "at anchor",
    2: "not under command",
    3: "restricted in manoeuvre",
    4: "constrained by draught",
    5: "moored",
    6: "aground",
    7: "fishing",
    8: "under way sailing",
}
POINTS = ["N", "NNE", "NE", "ENE", "E", "ESE", "SE", "SSE", "S", "SSW", "SW", "WSW", "W", "WNW", "NW", "NNW"]
BEAUFORT = [
    (0.5, "calm"),
    (1.6, "light air"),
    (3.4, "a light breeze"),
    (5.5, "a gentle breeze"),
    (8.0, "a moderate breeze"),
    (10.8, "a fresh breeze"),
    (13.9, "a strong breeze"),
    (17.2, "near gale"),
    (20.8, "gale"),
    (24.5, "strong gale"),
    (28.5, "storm"),
    (32.7, "violent storm"),
]
HELP = (
    "I answer short questions about live traffic, arrivals and weather. For example:\n"
    "• Where is NORDLYS?\n"
    "• When will 259139000 arrive?\n"
    "• Which vessels are expected in Bergen in the next 12 hours?\n"
    "• What is the weather in Tromsø?\n"
    "• Weather on the route of HAVILA CAPELLA"
)


class Api:
    def __init__(self, client: httpx.AsyncClient) -> None:
        self.client = client
        self.sources: list[str] = []

    async def get(self, path: str, **params: Any) -> tuple[int, Any]:
        response = await self.client.get(path, params=params or None)
        label = f"GET {path}"
        if response.status_code == 404:
            self.sources.append(f"{label} (no data)")
            return 404, response.json().get("detail", "not found")
        response.raise_for_status()
        self.sources.append(label)
        return 200, response.json()


class Answers:
    def __init__(self, api: Api, ports: Ports, now: datetime | None = None) -> None:
        self.api, self.ports = api, ports
        self.now = now or datetime.now(UTC)

    async def __call__(self, query: Query) -> tuple[str, Query]:
        """The answer, and the query with the vessel or port resolved (kept for follow-up questions)."""
        if query.intent in {"vessel_status", "vessel_eta", "vessel_weather"}:
            if not query.vessel:
                return "Which vessel? Give its name or 9-digit MMSI.", query
            mmsi, name = await self._vessel(query.vessel)
            if mmsi is None:
                return f"I found no vessel named like “{query.vessel}” in the live data.", query
            query = Query(query.intent, vessel=str(mmsi), hours=query.hours, by=query.by)
            handler = {
                "vessel_status": self.vessel_status,
                "vessel_eta": self.vessel_eta,
                "vessel_weather": self.vessel_weather,
            }[query.intent]
            return await handler(mmsi, name), query
        if query.intent in {"port_arrivals", "port_weather"}:
            if not query.port:
                return "Which port? For example Bergen, Tromsø or Stavanger.", query
            port = self.ports.lookup(query.port)
            if port is None:
                return f"“{query.port}” is not one of the ports MARLEY follows.", query
            query = Query(query.intent, port=port["port_id"], hours=query.hours, by=query.by)
            if query.intent == "port_weather":
                return await self.port_weather(port), query
            return await self.port_arrivals(port, query.hours), query
        return HELP, query

    # ------------------------------------------------------------ vessels

    async def _vessel(self, text: str) -> tuple[int | None, str | None]:
        if text.isdigit() and len(text) == 9:
            return int(text), None
        status, found = await self.api.get("/vessels/search", q=text.strip()[:60])
        if status == 404 or not found:
            return None, None
        wanted = fold(text)
        # Prefer the exact name, then a vessel with a destination, then the most recently seen.
        best = max(
            found,
            key=lambda v: (fold(v.get("name") or "") == wanted, bool(v.get("destination")), v.get("last_seen") or ""),
        )
        return best["mmsi"], best.get("name")

    async def _detail(self, mmsi: int) -> dict[str, Any] | None:
        status, data = await self.api.get(f"/vessels/{mmsi}")
        return None if status == 404 else data

    def _label(self, detail: dict[str, Any], mmsi: int, name: str | None = None) -> str:
        name = ((detail.get("static") or {}).get("name") or name or "").strip()
        return f"{name} (MMSI {mmsi})" if name else f"MMSI {mmsi}"

    def _destination(self, raw: str | None) -> str | None:
        if not raw or not raw.strip():
            return None
        port = self.ports.lookup(raw)
        return f"{port['name']} ({port['port_id']})" if port else raw.strip().title()

    async def vessel_status(self, mmsi: int, name: str | None) -> str:
        detail = await self._detail(mmsi)
        if not detail or not detail.get("position"):
            return f"MARLEY has no recent position for MMSI {mmsi}."
        pos, static = detail["position"], detail.get("static") or {}
        label = self._label(detail, mmsi, name)
        state = NAV_STATUS.get(pos.get("nav_status"), "")
        sog = pos.get("sog")
        moving = sog is not None and sog >= 0.5 and pos.get("nav_status") not in (1, 5, 6)
        if moving:
            course = f", course {pos['cog']:.0f}° ({compass(pos['cog'])})" if pos.get("cog") is not None else ""
            line = f"{label} is {state or 'under way'} at {sog:.1f} kn{course}"
        else:
            line = f"{label} is {state or 'stopped'}"
        line += f", at {lat_lon(pos['lat'], pos['lon'])}. Last report {self.when(pos['ts'])}."
        destination = self._destination(static.get("destination"))
        if destination:
            line += f"\nDestination: {destination}"
            eta = (detail.get("prediction") or {}).get("eta_predicted")
            if eta:
                line += f", MARLEY expects it {self.when(eta)}."
            elif static.get("ais_eta"):
                line += f", crew ETA {self.when(static['ais_eta'])}."
            else:
                line += "."
        return line

    async def vessel_eta(self, mmsi: int, name: str | None) -> str:
        detail = await self._detail(mmsi)
        if not detail:
            return f"MARLEY has no data for MMSI {mmsi}."
        static, prediction = detail.get("static") or {}, detail.get("prediction") or {}
        label = self._label(detail, mmsi, name)
        destination = self._destination(prediction.get("destination_port_id") or static.get("destination"))
        to = f" at {destination}" if destination else ""
        ais_eta = prediction.get("ais_eta") or static.get("ais_eta")
        if prediction.get("eta_predicted"):
            text = f"MARLEY expects {label}{to} {self.when(prediction['eta_predicted'])}."
            gap = prediction.get("ais_eta_minus_predicted_min")
            if ais_eta and gap is not None and abs(gap) >= 5:
                text += f" The crew's AIS ETA is {duration(abs(gap))} {'later' if gap > 0 else 'earlier'}."
            factors = top_factors(prediction.get("factors"))
            if factors:
                text += f"\nMain factors: {factors}."
            return text
        if ais_eta:
            return f"MARLEY has no prediction for {label} yet. The crew reports arriving{to} {self.when(ais_eta)}."
        return f"MARLEY has no prediction for {label}, and the crew has not entered an ETA{to}."

    async def vessel_weather(self, mmsi: int, name: str | None) -> str:
        status, data = await self.api.get(f"/vessels/{mmsi}/weather")
        label = name or f"MMSI {mmsi}"
        if status == 404:
            return f"MARLEY has no route weather for {label}: {data}"
        stations = [s for s in data.get("stations", []) if s.get("observations")][:3]
        destination = self._destination(data.get("destination_port_id"))
        if not stations:
            return f"No weather station reports near the route of {label}."
        lines = [f"Weather along the route of {label}" + (f" to {destination}:" if destination else ":")]
        for station in stations:
            where = f"{station['distance_km']:.0f} km from the route" if station.get("distance_km") is not None else ""
            lines.append(f"• {station['station_id']}{', ' + where if where else ''}: {self.conditions(station)}")
        return "\n".join(lines)

    # ------------------------------------------------------------ ports

    async def port_arrivals(self, port: dict[str, Any], hours: int) -> str:
        status, data = await self.api.get(f"/ports/{port['port_id']}/arrivals", hours_ahead=hours)
        if status == 404:
            return f"MARLEY has no arrivals for {port['name']}: {data}"
        head = f"{port['name']} ({port['port_id']}), next {hours} h"
        expected = [e for e in data.get("expected", []) if e.get("eta_predicted")]
        crew: list[dict[str, Any]] = []
        if expected:
            rows = [f"• {v.get('name') or v['mmsi']}, {self.when(v['eta_predicted'])}" for v in expected[:LIST_MAX]]
            text = f"{head}: {plural(len(expected), 'vessel')} expected (MARLEY predictions).\n" + "\n".join(rows)
        else:
            crew = await self._crew_arrivals(port, hours)
            if crew:
                rows = [f"• {v.get('name') or v['mmsi']}, {self.when(v['ais_eta'])}" for v in crew[:LIST_MAX]]
                text = (
                    f"{head}: {plural(len(crew), 'vessel')} report it as their destination. MARLEY has no "
                    "predictions yet, so these are the crews' AIS ETAs.\n" + "\n".join(rows)
                )
            else:
                text = f"{head}: no vessels are expected."
        more = len(expected or crew) - LIST_MAX
        if more > 0:
            text += f"\n…and {more} more."
        recent = data.get("recent", [])
        if recent:
            names = [r.get("name") or str(r["mmsi"]) for r in recent[:5]]
            text += f"\nArrived in the last 24 h: {', '.join(names)}" + (
                f" and {len(recent) - 5} more." if len(recent) > 5 else "."
            )
        return text

    async def _crew_arrivals(self, port: dict[str, Any], hours: int) -> list[dict[str, Any]]:
        """Live vessels whose AIS destination is this port and whose crew ETA falls in the window."""
        status, vessels = await self.api.get("/vessels")
        if status == 404:
            return []
        names = {fold(a) for a in [port["name"], port["port_id"], *port.get("aliases", [])]}
        start, end = self.now - timedelta(minutes=30), self.now + timedelta(hours=hours)
        found = []
        for vessel in vessels:
            eta = parse_time(vessel.get("ais_eta"))
            if eta and start <= eta <= end and fold(vessel.get("destination") or "") in names:
                found.append(vessel)
        return sorted(found, key=lambda v: v["ais_eta"])

    async def port_weather(self, port: dict[str, Any]) -> str:
        for radius in (60, 300):
            status, stations = await self.api.get("/weather/latest", lat=port["lat"], lon=port["lon"], radius_km=radius)
            stations = [s for s in stations if s.get("observations")] if status == 200 else []
            if stations:
                break
        if not stations:
            return f"No weather station reports near {port['name']}."
        # Nearest known distance first; a station without one only when none has a distance.
        station = min(stations, key=lambda s: (s.get("distance_km") is None, s.get("distance_km") or 0))
        distance = station.get("distance_km")
        where = f"station {station['station_id']}" + (f", {distance:.0f} km away" if distance is not None else "")
        return f"Weather at {port['name']} ({where}): {self.conditions(station)}"

    # ------------------------------------------------------------ wording

    def conditions(self, station: dict[str, Any]) -> str:
        obs = {o["element"]: o for o in station["observations"] if o.get("value") is not None}
        value = lambda key: obs[key]["value"] if key in obs else None  # noqa: E731
        parts = []
        if value("air_temperature") is not None:
            parts.append(f"{value('air_temperature'):.1f} °C")
        speed, direction = value("wind_speed"), value("wind_from_direction")
        if speed is not None:
            wind = f"wind {speed:.1f} m/s"
            if direction is not None and speed >= 0.5:
                wind += f" from the {compass(direction)}"
            parts.append(f"{wind}, {beaufort(speed)}")
        gust = value("max(wind_speed_of_gust PT1H)")
        if gust is not None and (speed is None or gust >= speed + 2):
            parts.append(f"gusts to {gust:.0f} m/s")
        # Wave height only: Frost also reports wave period and direction, which are not metres.
        waves = next((value(k) for k in obs if "wave" in k and "height" in k), None)
        if waves is not None:
            parts.append(f"waves {waves:.1f} m")
        rain = value("sum(precipitation_amount PT1H)")
        if rain is not None:
            parts.append("no rain in the last hour" if rain == 0 else f"{rain:.1f} mm of rain in the last hour")
        # A malformed timestamp parses to None: skip it, or max() would compare None with a datetime.
        times = [t for o in obs.values() if (t := parse_time(o["observed_at"])) is not None]
        observed = max(times, default=None)
        text = "; ".join(parts) or "no readings"
        return text[0].upper() + text[1:] + (f". Observed {self.when(observed)}." if observed else ".")

    def when(self, value: str | datetime | None) -> str:
        """'at 14:20 UTC (in 2 h 10 min)', with the day when it is not today."""
        moment = parse_time(value)
        if moment is None:
            return "at an unknown time"
        day = "" if moment.date() == self.now.date() else f"{moment:%a} {moment.day} {moment:%b}, "
        minutes = (moment - self.now).total_seconds() / 60
        relative = (
            "now" if abs(minutes) < 1 else f"in {duration(minutes)}" if minutes > 0 else f"{duration(-minutes)} ago"
        )
        return f"{'on ' if day else 'at '}{day}{moment:%H:%M} UTC ({relative})"


def parse_time(value: str | datetime | None) -> datetime | None:
    if value is None or isinstance(value, datetime):
        return value
    try:
        moment = datetime.fromisoformat(value)  # accepts a trailing "Z" since Python 3.11
    except ValueError:
        return None
    return moment if moment.tzinfo else moment.replace(tzinfo=UTC)


def duration(minutes: float) -> str:
    minutes = round(minutes)
    if minutes < 60:
        return f"{minutes} min"
    if minutes < 48 * 60:
        hours, rest = divmod(minutes, 60)
        return f"{hours} h {rest} min" if rest and hours < 10 else f"{hours} h"
    return f"{round(minutes / 1440)} days"


def compass(degrees: float) -> str:
    return POINTS[round((degrees % 360) / 22.5) % 16]


def beaufort(speed: float) -> str:
    return next((name for limit, name in BEAUFORT if speed < limit), "hurricane force")


def lat_lon(lat: float, lon: float) -> str:
    return f"{abs(lat):.2f}° {'N' if lat >= 0 else 'S'}, {abs(lon):.2f}° {'E' if lon >= 0 else 'W'}"


def plural(count: int, word: str) -> str:
    return f"{count} {word}{'' if count == 1 else 's'}"


def top_factors(factors: dict[str, Any] | None) -> str:
    numbers = [(k, v) for k, v in (factors or {}).items() if isinstance(v, int | float)]
    numbers.sort(key=lambda kv: abs(kv[1]), reverse=True)
    return ", ".join(f"{name.replace('_', ' ')} {value:+.0f} min" for name, value in numbers[:3])
