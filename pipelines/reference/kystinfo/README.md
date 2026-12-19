# Kystinfo reference layers

Downloaded from the Norwegian Coastal Administration (Kystverket) Kystinfo data order service on 2026-12-03.
Kystverket open data is published under NLOD 2.0: keep the attribution "Contains data from Kystverket".

| File | Kystinfo layer | Geometry | Features | Used for |
|---|---|---|---|---|
| `farled_gyldig.geojson` | CURRENT-Main and sub-main (fairways) | LineString | 1,140 (214 `Hovedled` main, 926 `Biled` secondary) | Remaining distance along the fairway (ETA feature) |
| `ssn_ispshavneanlegg.geojson` | ISPS port facilities | Point | 631 (all `Godkjent`, approved) | `ref.ports`, arrival detection |
| `anchorage.geojson` | Anchorage areas for sea transport | Polygon | 250 | Separates "at anchor" from "arrived"; congestion signal |

## Projection

The files are in **EPSG:3575** (North Pole LAEA Europe, metres), not latitude/longitude.
AIS (Open Waters), the API and the map use **EPSG:4326**. `pipelines/ingestion/kystinfo.py` reads the
projection from each file's `crs` member and reprojects with pyproj, so a re-order in another projection
still works. After reprojection GeoJSON coordinates are `[lon, lat]` (longitude first).

## Loading

`python -m ingestion.kystinfo_loader` (Airflow DAG `marley_pipeline`, task group `reference`: runs when `ref.ports` is empty, or with `{"reload_reference": true}`) writes `bronze.kystinfo_*` and replaces
`ref.ports`, `ref.port_facilities`, `ref.fairways` and `ref.anchorages` in PostgreSQL. A port is one UN/LOCODE
(the prefix of `portfacilityno`): its centre is the densest cluster of facilities of its most common harbour,
so outlying terminals under the same code (e.g. Austevoll under NOBGO) stay facilities only.

## Key fields

- Fairways: `id`, `navn` (name), `farledtype` (`Hovedled` / `Biled`), `farlednummer`.
- ISPS facilities: `portfacilityno` (e.g. `NOAHM-0001`, stable ID), `locationnamenor`, `harbour`, `functionsnor`, `hascruisefunction`, `councilname`, `countyname`.
- Anchorages: `ankringid`, `ankringnavn` (name), `hovedkommune`, `forventetmaksstorrelse` (expected max ship size, free text), `ankerklassifisering`.

Static data: refresh by ordering again from Kystinfo and replacing the files (keep the same names).
