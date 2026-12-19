"""Generate realistic synthetic HAIS export files, so the whole batch chain runs without the real export.

Vessels sail coastal routes between 11 Norwegian ports (positions from the Kystinfo reference layer),
moor for a while and sail on: one position a minute under way, one every 3 minutes moored, with a
cruise speed per voyage, a slow approach into port and speed noise. Every row also carries the
vessel's static data (type, name, size, declared destination), like a Kystverket CSV export.

One file per UTC day is written to data/landing/hais/ in the format .env expects by default
(HAIS_FORMAT=csv, ';' separator, header row). Kafka Connect streams the files into hais.raw, then
the marley_pipeline DAG takes them through Bronze, Silver, Gold and model training.

Volume: about 900 rows per vessel per day (~115 bytes each). The defaults give ~1.2 M rows
(~140 MB); --vessels 1000 --days 30 gives ~26 M rows (~3 GB), the scale that needs Spark.

Usage (needs pyproj, as the Airflow image has):
  docker compose exec airflow python /opt/marley/pipelines/tools/generate_hais.py
  python pipelines/tools/generate_hais.py --vessels 1000 --days 30
"""

from __future__ import annotations

import argparse
import math
import os
import random
import sys
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TextIO

PIPELINES_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PIPELINES_DIR))
from ingestion import kystinfo  # noqa: E402

# First names listed in pipelines/config/hais.yaml, so Silver maps them with no configuration.
HEADER = (
    "mmsi;date_time_utc;lat;lon;sog;cog;true_heading;nav_status;message_nr;"
    "ship_type;name;length;draught;destination;imo;call_sign"
)

# Sea legs between neighbouring ports: offshore waypoints keep the tracks off land.
LEGS: dict[tuple[str, str], list[tuple[float, float]]] = {
    ("NOOSL", "NOKRS"): [(59.60, 10.62), (59.00, 10.55), (58.40, 9.20)],
    ("NOKRS", "NOSVG"): [(57.95, 7.00), (58.50, 5.40)],
    ("NOSVG", "NOHAU"): [(59.20, 5.40)],
    ("NOHAU", "NOBGO"): [(59.80, 5.10), (60.25, 5.05)],
    ("NOBGO", "NOFRO"): [(60.80, 4.75), (61.40, 4.80)],
    ("NOFRO", "NOAES"): [(62.00, 4.90), (62.40, 5.60)],
    ("NOAES", "NOMOL"): [(62.62, 6.60)],
    ("NOMOL", "NOTRD"): [(63.05, 7.20), (63.70, 8.60), (63.60, 9.80)],
    ("NOTRD", "NOBOO"): [(63.70, 9.70), (64.60, 10.50), (66.00, 12.30), (67.10, 13.90)],
    ("NOBOO", "NOTOS"): [(68.00, 13.90), (68.90, 15.50), (69.60, 17.40)],
}

# AIS ship type: share of the fleet, cruise speed (kn), length range (m), time in port (h).
FLEET = {
    70: (0.30, 12.0, (90, 190), (4, 14)),  # cargo
    80: (0.12, 11.5, (110, 250), (6, 20)),  # tanker
    60: (0.25, 16.0, (60, 140), (0.5, 2)),  # passenger / ferry
    40: (0.05, 28.0, (25, 45), (0.5, 1.5)),  # high-speed craft
    30: (0.13, 9.5, (20, 70), (6, 30)),  # fishing
    52: (0.10, 10.0, (25, 45), (2, 10)),  # tug / service
    37: (0.05, 7.0, (8, 15), (6, 48)),  # pleasure craft: kept out of Gold (GDPR)
}
SHUTTLES = {60, 40, 37}  # sail back and forth on one leg
STEP_SAILING_S, STEP_MOORED_S = 60, 180
APPROACH_NM, APPROACH_KN = 3.0, 6.0


@dataclass(frozen=True)
class Vessel:
    mmsi: int
    ship_type: int
    static: str  # ship_type;name;length;draught
    ids: str  # imo;call_sign


def make_vessel(index: int, rng: random.Random) -> Vessel:
    ship_type = rng.choices(list(FLEET), weights=[f[0] for f in FLEET.values()])[0]
    lmin, lmax = FLEET[ship_type][2]
    length = rng.randint(lmin, lmax)
    draught = min(14.0, 1.5 + length / 25)
    imo = str(9_000_000 + index) if length > 50 else ""
    return Vessel(
        mmsi=257_000_000 + index,
        ship_type=ship_type,
        static=f"{ship_type};MARLEY {index:04d};{length};{draught:.1f}",
        ids=f"{imo};LG{index:04d}",
    )


def graph() -> dict[str, list[str]]:
    result: dict[str, list[str]] = {}
    for a, b in LEGS:
        result.setdefault(a, []).append(b)
        result.setdefault(b, []).append(a)
    return result


def leg(ports: dict[str, dict], a: str, b: str) -> list[tuple[float, float]]:
    waypoints = LEGS.get((a, b)) or list(reversed(LEGS[(b, a)]))
    return [(ports[a]["lat"], ports[a]["lon"]), *waypoints, (ports[b]["lat"], ports[b]["lon"])]


def bearing(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2, dl = math.radians(lat1), math.radians(lat2), math.radians(lon2 - lon1)
    y = math.sin(dl) * math.cos(p2)
    x = math.cos(p1) * math.sin(p2) - math.sin(p1) * math.cos(p2) * math.cos(dl)
    return (math.degrees(math.atan2(y, x)) + 360) % 360


def sail(
    path: list[tuple[float, float]], t: datetime, cruise: float, rng: random.Random
) -> Iterator[tuple[datetime, float, float, float, float]]:
    """(time, lat, lon, sog, cog) every STEP_SAILING_S along ``path``, until its last point."""
    lengths = [kystinfo.haversine_nm(*path[i], *path[i + 1]) for i in range(len(path) - 1)]
    remaining, seg, done = sum(lengths), 0, 0.0  # nm left, current segment, nm sailed on it
    while remaining > 0.05:
        speed = max(0.5, (APPROACH_KN if remaining < APPROACH_NM else cruise) * rng.uniform(0.92, 1.08))
        step = min(speed * STEP_SAILING_S / 3600, remaining)
        remaining, done = remaining - step, done + step
        while seg < len(lengths) - 1 and done > lengths[seg]:
            done, seg = done - lengths[seg], seg + 1
        f = min(done / lengths[seg], 1.0) if lengths[seg] else 1.0
        (la1, lo1), (la2, lo2) = path[seg], path[seg + 1]
        t += timedelta(seconds=STEP_SAILING_S)
        yield t, la1 + f * (la2 - la1), lo1 + f * (lo2 - lo1), speed, bearing(la1, lo1, la2, lo2)


def destination_text(port: dict, rng: random.Random) -> str:
    """What a crew types: mostly the port name, sometimes the UN/LOCODE with a space."""
    pid = port["port_id"]
    return f"{pid[:2]} {pid[2:]}" if rng.random() < 0.3 else port["name"].upper()


def track(vessel: Vessel, ports: dict[str, dict], start: datetime, end: datetime, rng: random.Random) -> Iterator[str]:
    """CSV rows (without newline) for one vessel: moored, sailing, moored, ... until ``end``."""
    links = graph()
    here = rng.choice(sorted(links))
    there = rng.choice(links[here])
    shuttle = vessel.ship_type in SHUTTLES
    dwell = FLEET[vessel.ship_type][3]
    t = start + timedelta(minutes=rng.randint(0, 600))
    while t < end:
        port, dest = ports[here], destination_text(ports[there], rng)
        jlat, jlon = (rng.uniform(-0.3, 0.3) * port["radius_nm"] / 60 for _ in range(2))
        leave = t + timedelta(hours=rng.uniform(*dwell))
        while t < min(leave, end):
            yield f"{vessel.mmsi};{t:%Y-%m-%d %H:%M:%S};{port['lat'] + jlat:.6f};{port['lon'] + jlon:.6f};" \
                  f"{rng.uniform(0, 0.3):.1f};0.0;511;5;1;{vessel.static};{dest};{vessel.ids}"  # fmt: skip
            t += timedelta(seconds=STEP_MOORED_S)
        cruise = FLEET[vessel.ship_type][1] * rng.uniform(0.85, 1.15)
        for ts, lat, lon, sog, cog in sail(leg(ports, here, there), t, cruise, rng):
            if ts >= end:
                return
            t = ts
            yield f"{vessel.mmsi};{t:%Y-%m-%d %H:%M:%S};{lat:.6f};{lon:.6f};{sog:.1f};{cog:.1f};" \
                  f"{round(cog) % 360};0;1;{vessel.static};{dest};{vessel.ids}"  # fmt: skip
        here, there = there, (here if shuttle else rng.choice(links[there]))


def generate(out: Path, vessels: int, days: int, seed: int) -> tuple[int, list[Path]]:
    ports = {p["port_id"]: p for p in kystinfo.load_all()["ports"]}
    missing = {p for pair in LEGS for p in pair} - set(ports)
    if missing:
        raise SystemExit(f"Ports not in the Kystinfo reference layer: {sorted(missing)}")
    rng = random.Random(seed)
    end = datetime.now(UTC).replace(second=0, microsecond=0) - timedelta(hours=1)
    start = end - timedelta(days=days)
    out.mkdir(parents=True, exist_ok=True)

    files: dict[str, tuple[Path, TextIO]] = {}
    rows = 0
    try:
        for index in range(vessels):
            vrng = random.Random(rng.random())
            vessel = make_vessel(index, vrng)
            for row in track(vessel, ports, start, end, vrng):
                day = row[10:20]  # date part of date_time_utc
                if day not in files:
                    # Dot-prefixed while written: Kafka Connect only picks a file up once it is renamed.
                    tmp = out / f".hais_{day}_s{seed}.csv.part"
                    handle = tmp.open("w", encoding="utf-8", newline="\n")
                    handle.write(HEADER + "\n")
                    files[day] = (tmp, handle)
                files[day][1].write(row + "\n")
                rows += 1
    finally:
        done = []
        for tmp, handle in files.values():
            handle.close()
            final = tmp.with_name(tmp.name[1:].removesuffix(".part"))
            os.replace(tmp, final)
            done.append(final)
    return rows, sorted(done)


def main() -> None:
    landing = Path(os.getenv("LANDING_DIR") or PIPELINES_DIR.parent / "data" / "landing")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--vessels", type=int, default=100)
    parser.add_argument("--days", type=int, default=14)
    parser.add_argument("--seed", type=int, default=42, help="same seed, same data")
    parser.add_argument("--out", type=Path, default=landing / "hais")
    args = parser.parse_args()
    rows, files = generate(args.out, args.vessels, args.days, args.seed)
    size = sum(f.stat().st_size for f in files)
    print(f"Wrote {rows:,} rows ({size / 1e6:,.0f} MB) for {args.vessels} vessels in {len(files)} files to {args.out}")


if __name__ == "__main__":
    main()
