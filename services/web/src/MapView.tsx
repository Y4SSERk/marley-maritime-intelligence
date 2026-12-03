import {
  type ExpressionSpecification,
  type FilterSpecification,
  type GeoJSONSource,
  Map as MapLibreMap,
  NavigationControl,
  setWorkerUrl,
} from "maplibre-gl";
import "maplibre-gl/dist/maplibre-gl.css";
// MapLibre 6 runs tiling in a separate module worker; let Vite emit it as a hashed asset.
import workerUrl from "maplibre-gl/dist/maplibre-gl-worker.mjs?url";
import { useEffect, useRef } from "react";
import { api, type TrackPoint, type VesselSummary } from "./api";
import { CATEGORY_COLORS, isUnderWay, vesselCategory } from "./format";
import type { LiveVessels } from "./live";
import { loadPorts, resolvePort } from "./ports";

// Free vector basemap, no key (OpenFreeMap, OpenStreetMap data). Override with VITE_MAP_STYLE.
const MAP_STYLE = import.meta.env.VITE_MAP_STYLE ?? "https://tiles.openfreemap.org/styles/positron";
const LABEL_FONT = ["Noto Sans Regular"];
const TRACK_HOURS = 6;

setWorkerUrl(workerUrl);

type LineFeature = GeoJSON.Feature<GeoJSON.LineString>;
const emptyCollection = (): GeoJSON.FeatureCollection => ({ type: "FeatureCollection", features: [] });
const line = (coordinates: GeoJSON.Position[]): LineFeature => ({
  type: "Feature",
  properties: {},
  geometry: { type: "LineString", coordinates },
});

const categoryColor: ExpressionSpecification = [
  "match",
  ["get", "category"],
  ...Object.entries(CATEGORY_COLORS).flat(),
  CATEGORY_COLORS.other,
] as unknown as ExpressionSpecification;

function vesselFeatures(vessels: Iterable<VesselSummary>): GeoJSON.FeatureCollection {
  const features: GeoJSON.Feature[] = [];
  for (const v of vessels) {
    const heading = v.heading != null && v.heading < 360 ? v.heading : v.cog;
    features.push({
      type: "Feature",
      id: v.mmsi,
      geometry: { type: "Point", coordinates: [v.lon, v.lat] },
      properties: {
        mmsi: v.mmsi,
        name: v.name ?? String(v.mmsi),
        category: vesselCategory(v.ship_type),
        rotation: heading ?? 0,
        moving: isUnderWay(v.sog, v.nav_status) && heading != null,
        underway: isUnderWay(v.sog, v.nav_status),
      },
    });
  }
  return { type: "FeatureCollection", features };
}

/** Layer filters: arrows for moving vessels, dots for the rest; optionally only vessels under way. */
function vesselFilters(underWayOnly: boolean): { moving: FilterSpecification; stopped: FilterSpecification } {
  const moving: FilterSpecification = ["get", "moving"];
  const stopped: FilterSpecification = ["!", ["get", "moving"]];
  if (!underWayOnly) return { moving, stopped };
  return { moving: ["all", moving, ["get", "underway"]], stopped: ["all", stopped, ["get", "underway"]] };
}

/** Arrow icon drawn once on a canvas; SDF so the layer can colour it per vessel type. */
function arrowImage(): ImageData {
  const size = 24;
  const ctx = document.createElement("canvas").getContext("2d")!;
  ctx.canvas.width = ctx.canvas.height = size;
  ctx.beginPath();
  ctx.moveTo(12, 1);
  ctx.lineTo(21, 22);
  ctx.lineTo(12, 17);
  ctx.lineTo(3, 22);
  ctx.closePath();
  ctx.fillStyle = "#000";
  ctx.fill();
  return ctx.getImageData(0, 0, size, size);
}

interface Props {
  live: LiveVessels;
  selected: number | null;
  onSelect: (mmsi: number | null) => void;
  underWayOnly: boolean;
  focus: { mmsi: number; at: number } | null;
}

export function MapView({ live, selected, onSelect, underWayOnly, focus }: Props) {
  const container = useRef<HTMLDivElement>(null);
  const mapRef = useRef<MapLibreMap | null>(null);
  const ready = useRef(false);
  const track = useRef<GeoJSON.Position[]>([]);
  const trackEnd = useRef<string | null>(null); // ts of the last track point
  const underWayRef = useRef(underWayOnly);
  underWayRef.current = underWayOnly;
  const selectedRef = useRef(selected);
  const onSelectRef = useRef(onSelect);
  onSelectRef.current = onSelect;
  selectedRef.current = selected;

  // Map, sources and layers: created once.
  useEffect(() => {
    const map = new MapLibreMap({
      container: container.current!,
      style: MAP_STYLE,
      center: [11, 64.5],
      zoom: 4.3,
      attributionControl: { compact: true },
    });
    mapRef.current = map;
    map.addControl(new NavigationControl({ showCompass: false }), "top-right");

    let frame = 0;
    const flush = () => {
      frame = 0;
      if (!ready.current) return;
      (map.getSource("vessels") as GeoJSONSource).setData(vesselFeatures(live.vessels.values()));
      extendTrack();
      drawDestination();
    };
    // At most one redraw per animation frame, however many messages arrive.
    const unsubscribe = live.subscribe(() => {
      if (!frame) frame = requestAnimationFrame(flush);
    });

    map.on("load", () => {
      map.addImage("vessel-arrow", arrowImage(), { sdf: true });
      map.addSource("vessels", { type: "geojson", data: emptyCollection() });
      map.addSource("track", { type: "geojson", data: emptyCollection() });
      map.addSource("destination", { type: "geojson", data: emptyCollection() });
      map.addSource("ports", { type: "geojson", data: emptyCollection() });

      map.addLayer({
        id: "ports",
        type: "circle",
        source: "ports",
        paint: {
          "circle-radius": ["interpolate", ["linear"], ["zoom"], 4, 2.5, 9, 5],
          "circle-color": "#fff",
          "circle-stroke-color": "#0b2545",
          "circle-stroke-width": 1.5,
        },
      });
      map.addLayer({
        id: "port-labels",
        type: "symbol",
        source: "ports",
        minzoom: 6,
        layout: { "text-field": ["get", "name"], "text-font": LABEL_FONT, "text-size": 11, "text-offset": [0, 1.1] },
        paint: { "text-color": "#0b2545", "text-halo-color": "#fff", "text-halo-width": 1.2 },
      });
      map.addLayer({
        id: "destination",
        type: "line",
        source: "destination",
        paint: { "line-color": "#0b2545", "line-width": 1.5, "line-dasharray": [2, 2], "line-opacity": 0.7 },
      });
      map.addLayer({
        id: "track",
        type: "line",
        source: "track",
        layout: { "line-join": "round", "line-cap": "round" },
        paint: { "line-color": "#e4572e", "line-width": 2.5 },
      });
      map.addLayer({
        id: "selected",
        type: "circle",
        source: "vessels",
        filter: ["==", ["get", "mmsi"], -1],
        paint: {
          "circle-radius": 13,
          "circle-color": "rgba(228,87,46,0.15)",
          "circle-stroke-color": "#e4572e",
          "circle-stroke-width": 2,
        },
      });
      map.addLayer({
        id: "vessels-stopped",
        type: "circle",
        source: "vessels",
        filter: vesselFilters(underWayRef.current).stopped,
        paint: {
          "circle-radius": ["interpolate", ["linear"], ["zoom"], 4, 2, 10, 5],
          "circle-color": categoryColor,
          "circle-stroke-color": "#fff",
          "circle-stroke-width": 0.8,
        },
      });
      map.addLayer({
        id: "vessels-moving",
        type: "symbol",
        source: "vessels",
        filter: vesselFilters(underWayRef.current).moving,
        layout: {
          "icon-image": "vessel-arrow",
          "icon-size": ["interpolate", ["linear"], ["zoom"], 4, 0.45, 10, 0.85],
          "icon-rotate": ["get", "rotation"],
          "icon-rotation-alignment": "map",
          "icon-allow-overlap": true,
          "icon-ignore-placement": true,
        },
        paint: { "icon-color": categoryColor, "icon-halo-color": "#fff", "icon-halo-width": 1 },
      });
      map.addLayer({
        id: "vessel-labels",
        type: "symbol",
        source: "vessels",
        minzoom: 9,
        layout: { "text-field": ["get", "name"], "text-font": LABEL_FONT, "text-size": 11, "text-offset": [0, 1.2] },
        paint: { "text-color": "#333", "text-halo-color": "#fff", "text-halo-width": 1.2 },
      });

      ready.current = true;
      flush();
      loadPorts()
        .then((list) => {
          (map.getSource("ports") as GeoJSONSource).setData({
            type: "FeatureCollection",
            features: list.map((p) => ({
              type: "Feature",
              geometry: { type: "Point", coordinates: [p.lon, p.lat] },
              properties: { name: p.name, port_id: p.port_id },
            })),
          });
          drawDestination();
        })
        .catch(() => undefined); // ports are context only; the map works without them
    });

    for (const layer of ["vessels-moving", "vessels-stopped"]) {
      map.on("click", layer, (e) => {
        const mmsi = e.features?.[0]?.properties?.mmsi;
        if (typeof mmsi === "number") onSelectRef.current(mmsi);
      });
      map.on("mouseenter", layer, () => (map.getCanvas().style.cursor = "pointer"));
      map.on("mouseleave", layer, () => (map.getCanvas().style.cursor = ""));
    }
    map.on("click", (e) => {
      if (!map.queryRenderedFeatures(e.point, { layers: ["vessels-moving", "vessels-stopped"] }).length) {
        onSelectRef.current(null);
      }
    });

    // Live positions of the selected vessel extend its track.
    function extendTrack() {
      const mmsi = selectedRef.current;
      const vessel = mmsi != null ? live.vessels.get(mmsi) : undefined;
      if (!vessel || !trackEnd.current || vessel.ts <= trackEnd.current) return;
      track.current.push([vessel.lon, vessel.lat]);
      trackEnd.current = vessel.ts;
      (map.getSource("track") as GeoJSONSource).setData(line(track.current));
    }

    // Dashed line from the selected vessel to its destination port.
    function drawDestination() {
      const mmsi = selectedRef.current;
      const vessel = mmsi != null ? live.vessels.get(mmsi) : undefined;
      const port = vessel && resolvePort(vessel.destination_port_id, vessel.destination);
      const source = map.getSource("destination") as GeoJSONSource | undefined;
      source?.setData(
        vessel && port
          ? line([
              [vessel.lon, vessel.lat],
              [port.lon, port.lat],
            ])
          : emptyCollection(),
      );
    }

    return () => {
      unsubscribe();
      cancelAnimationFrame(frame);
      ready.current = false;
      map.remove();
      mapRef.current = null;
    };
  }, [live]);

  // Selection: highlight, then load the track of the last hours.
  useEffect(() => {
    const map = mapRef.current;
    track.current = [];
    trackEnd.current = null;
    if (!map || !ready.current) return;
    map.setFilter("selected", ["==", ["get", "mmsi"], selected ?? -1]);
    (map.getSource("track") as GeoJSONSource).setData(emptyCollection());
    if (selected == null) {
      (map.getSource("destination") as GeoJSONSource).setData(emptyCollection());
      return;
    }
    const abort = new AbortController();
    api
      .track(selected, TRACK_HOURS, abort.signal)
      .then((points: TrackPoint[]) => {
        const vessel = live.vessels.get(selected);
        track.current = points.map((p) => [p.lon, p.lat]);
        trackEnd.current = points.at(-1)?.ts ?? vessel?.ts ?? "";
        if (vessel && vessel.ts > trackEnd.current) {
          track.current.push([vessel.lon, vessel.lat]);
          trackEnd.current = vessel.ts;
        }
        (map.getSource("track") as GeoJSONSource).setData(line(track.current));
      })
      .catch(() => undefined);
    return () => abort.abort();
  }, [selected, live]);

  useEffect(() => {
    const map = mapRef.current;
    if (!map || !ready.current) return;
    const { moving, stopped } = vesselFilters(underWayOnly);
    map.setFilter("vessels-moving", moving);
    map.setFilter("vessels-stopped", stopped);
  }, [underWayOnly]);

  useEffect(() => {
    const vessel = focus ? live.vessels.get(focus.mmsi) : undefined;
    const map = mapRef.current;
    if (!vessel || !map) return;
    // Keep the vessel clear of the panel: a left sidebar on wide screens, a bottom sheet on narrow ones (styles.css).
    const narrow = window.matchMedia("(max-width: 720px)").matches;
    // offset applies to this flight only (padding would stay on the camera).
    const offset: [number, number] = narrow ? [0, -map.getContainer().clientHeight * 0.27] : [176, 0];
    map.flyTo({ center: [vessel.lon, vessel.lat], zoom: Math.max(map.getZoom(), 9), offset });
  }, [focus, live]);

  return <div ref={container} className="map" />;
}
