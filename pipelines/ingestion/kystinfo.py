"""Parse the Kystverket Kystinfo GeoJSON layers into WGS 84 rows (no Spark, unit-tested).

The files come in EPSG:3575 (polar LAEA, metres); AIS and the rest of MARLEY use
EPSG:4326 latitude/longitude, so every geometry is reprojected here. GeoJSON output keeps
the standard [lon, lat] order; row columns are named lat/lon explicitly.
"""

from __future__ import annotations

import itertools
import json
import math
import re
from collections import Counter, defaultdict
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from pyproj import Transformer

from .common.settings import PIPELINES_DIR

KYSTINFO_DIR = PIPELINES_DIR / "reference" / "kystinfo"
FAIRWAYS_FILE = "farled_gyldig.geojson"
FACILITIES_FILE = "ssn_ispshavneanlegg.geojson"
ANCHORAGES_FILE = "anchorage.geojson"

EARTH_RADIUS_NM = 3440.065
DECIMALS = 6  # about 0.1 m

# Port area around the main harbour centre: farthest main-harbour facility + margin, clamped.
PORT_RADIUS_MARGIN_NM = 0.5
PORT_RADIUS_MIN_NM = 1.0
PORT_RADIUS_MAX_NM = 3.0
PORT_CLUSTER_NM = 3.0  # facilities this close to each other form the port's core

Row = dict[str, Any]

# Rough bounds of Norwegian waters incl. Svalbard: a wrong source projection lands far outside.
LAT_RANGE = (55.0, 82.0)
LON_RANGE = (-12.0, 35.0)


# ---------------------------------------------------------------- geometry helpers


def source_epsg(collection: dict[str, Any]) -> int:
    """EPSG code from the legacy "crs" member; RFC 7946 GeoJSON without it is WGS 84."""
    name = (collection.get("crs") or {}).get("properties", {}).get("name", "")
    match = re.search(r"EPSG:+(\d+)$", name)
    return int(match.group(1)) if match else 4326


def reproject(coords: Any, transformer: Transformer) -> Any:
    """Reproject nested GeoJSON coordinates to [lon, lat], dropping any Z value."""
    if coords and isinstance(coords[0], (int, float)):
        lon, lat = transformer.transform(coords[0], coords[1])
        return [round(lon, DECIMALS), round(lat, DECIMALS)]
    return [reproject(c, transformer) for c in coords]


def positions(coords: Any) -> Iterable[tuple[float, float]]:
    """All (lon, lat) positions of nested GeoJSON coordinates."""
    if coords and isinstance(coords[0], (int, float)):
        yield coords[0], coords[1]
        return
    for c in coords:
        yield from positions(c)


def bbox(geometry: dict[str, Any]) -> Row:
    lons, lats = zip(*positions(geometry["coordinates"]), strict=True)
    return {"min_lat": min(lats), "min_lon": min(lons), "max_lat": max(lats), "max_lon": max(lons)}


def haversine_nm(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    a = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(math.radians(lon2 - lon1) / 2) ** 2
    return 2 * EARTH_RADIUS_NM * math.asin(math.sqrt(a))


def line_length_nm(coords: list[list[float]]) -> float:
    return sum(haversine_nm(a[1], a[0], b[1], b[0]) for a, b in itertools.pairwise(coords))


def read_layer(path: Path) -> list[dict[str, Any]]:
    """Features of a GeoJSON file with geometries reprojected to WGS 84."""
    collection = json.loads(path.read_text(encoding="utf-8"))
    transformer = Transformer.from_crs(source_epsg(collection), 4326, always_xy=True)
    features = []
    for feature in collection["features"]:
        geometry = feature.get("geometry")
        if not geometry:
            continue
        geometry = {"type": geometry["type"], "coordinates": reproject(geometry["coordinates"], transformer)}
        features.append({"properties": feature.get("properties") or {}, "geometry": geometry})
    return features


# ---------------------------------------------------------------- text helpers


def clean(value: Any) -> str | None:
    if value is None:
        return None
    text = " ".join(str(value).split())
    return text or None


_FOLD_SHORT = str.maketrans({"Æ": "AE", "Ø": "O", "Å": "A", "Ä": "A", "Ö": "O", "Ü": "U", "É": "E"})
_FOLD_LONG = str.maketrans({"Æ": "AE", "Ø": "OE", "Å": "AA", "Ä": "AE", "Ö": "OE", "Ü": "UE", "É": "E"})


def spellings(name: str) -> set[str]:
    """Upper-case spellings of a place name as typed into AIS (no Norwegian letters on many units)."""
    upper = name.upper()
    return {upper, upper.translate(_FOLD_SHORT), upper.translate(_FOLD_LONG)}


# ---------------------------------------------------------------- layers


def facility_rows(features: list[dict[str, Any]]) -> list[Row]:
    rows = []
    for feature in features:
        p = feature["properties"]
        facility_id = clean(p.get("portfacilityno"))
        if not facility_id or "-" not in facility_id:
            continue
        lon, lat = feature["geometry"]["coordinates"][:2]
        rows.append(
            {
                "facility_id": facility_id.upper(),
                "port_id": facility_id.split("-")[0].upper(),
                "name": clean(p.get("locationnamenor")) or facility_id,
                "harbour": clean(p.get("harbour")),
                "operator": clean(p.get("operatorcompanyname")) or clean(p.get("ownercompanyname")),
                "functions": [f for f in (clean(x) for x in (p.get("functionsnor") or "").split(",")) if f],
                "cruise": (clean(p.get("hascruisefunction")) or "").lower() == "ja",
                "lat": lat,
                "lon": lon,
            }
        )
    return sorted(rows, key=lambda r: r["facility_id"])


def densest_cluster(facilities: list[Row]) -> list[Row]:
    """Facilities within PORT_CLUSTER_NM of the facility with the most such neighbours.

    Keeps outliers that share the harbour name (e.g. Northern Lights, 13 nm out of Bergen)
    from pulling the port centre into the fjord.
    """

    def distances(a: Row) -> list[float]:
        return [haversine_nm(a["lat"], a["lon"], b["lat"], b["lon"]) for b in facilities]

    # Most neighbours wins; ties go to the most central facility (smallest total distance).
    best = max(
        facilities,
        key=lambda a: (sum(d <= PORT_CLUSTER_NM for d in distances(a)), -sum(distances(a))),
    )
    return [b for b, d in zip(facilities, distances(best), strict=True) if d <= PORT_CLUSTER_NM]


def port_rows(facilities: list[Row]) -> list[Row]:
    """One port per UN/LOCODE: centre and radius of its main (most frequent) harbour.

    Facilities of other harbours under the same LOCODE (e.g. Austevoll under NOBGO) stay in
    ref.port_facilities; they are not stretched into one huge circle.
    """
    by_port: dict[str, list[Row]] = defaultdict(list)
    for facility in facilities:
        by_port[facility["port_id"]].append(facility)

    ports = []
    for port_id, members in sorted(by_port.items()):
        harbours = Counter(f["harbour"] for f in members if f["harbour"])
        main = harbours.most_common(1)[0][0] if harbours else None
        core = densest_cluster([f for f in members if f["harbour"] == main] or members)
        lat = sum(f["lat"] for f in core) / len(core)
        lon = sum(f["lon"] for f in core) / len(core)
        spread = max(haversine_nm(lat, lon, f["lat"], f["lon"]) for f in core)
        radius = min(max(spread + PORT_RADIUS_MARGIN_NM, PORT_RADIUS_MIN_NM), PORT_RADIUS_MAX_NM)
        names = {port_id, f"{port_id[:2]} {port_id[2:]}"}
        for harbour in harbours:
            names |= spellings(harbour)
        ports.append(
            {
                "port_id": port_id,
                "name": main or port_id,
                "lat": round(lat, DECIMALS),
                "lon": round(lon, DECIMALS),
                "radius_nm": round(radius, 2),
                "aliases": names,
            }
        )

    # A harbour name shared by two LOCODEs cannot identify a destination: drop it from both.
    counts = Counter(alias for port in ports for alias in port["aliases"])
    for port in ports:
        port["aliases"] = sorted(a for a in port["aliases"] if counts[a] == 1)
    return ports


def fairway_rows(features: list[dict[str, Any]]) -> list[Row]:
    rows = []
    for feature in features:
        p, geometry = feature["properties"], feature["geometry"]
        lines = [geometry["coordinates"]] if geometry["type"] == "LineString" else geometry["coordinates"]
        rows.append(
            {
                "fairway_id": int(p["id"]),
                "name": clean(p.get("navn")),
                "fairway_type": clean(p.get("farledtype")) or "Ukjent",
                "fairway_number": clean(p.get("farlednummer")),
                "geom": json.dumps(geometry, separators=(",", ":")),
                "length_nm": round(sum(line_length_nm(line) for line in lines), 3),
                **bbox(geometry),
            }
        )
    return sorted(rows, key=lambda r: r["fairway_id"])


def anchorage_rows(features: list[dict[str, Any]]) -> list[Row]:
    rows = []
    for feature in features:
        p, geometry = feature["properties"], feature["geometry"]
        classification = re.match(r"\s*(\d+)", p.get("ankerklassifisering") or "")
        rows.append(
            {
                "anchorage_id": int(p["ankringid"]),
                "name": clean(p.get("ankringnavn")),
                "municipality": clean(p.get("hovedkommune")),
                "max_vessel": clean(p.get("forventetmaksstorrelse")),
                "classification": int(classification.group(1)) if classification else None,
                "geom": json.dumps(geometry, separators=(",", ":")),
                **bbox(geometry),
            }
        )
    return sorted(rows, key=lambda r: r["anchorage_id"])


def check_bounds(table: str, rows: list[dict]) -> None:
    for row in rows:
        lats = [row[k] for k in ("lat", "min_lat", "max_lat") if k in row]
        lons = [row[k] for k in ("lon", "min_lon", "max_lon") if k in row]
        if not all(LAT_RANGE[0] <= v <= LAT_RANGE[1] for v in lats) or not all(
            LON_RANGE[0] <= v <= LON_RANGE[1] for v in lons
        ):
            raise ValueError(f"ref.{table}: row outside Norwegian waters, check the source projection: {row}")


def load_all(directory: Path = KYSTINFO_DIR) -> dict[str, list[Row]]:
    """All reference rows, keyed by ref.<table> name."""
    facilities = facility_rows(read_layer(directory / FACILITIES_FILE))
    return {
        "ports": port_rows(facilities),
        "port_facilities": facilities,
        "fairways": fairway_rows(read_layer(directory / FAIRWAYS_FILE)),
        "anchorages": anchorage_rows(read_layer(directory / ANCHORAGES_FILE)),
    }
