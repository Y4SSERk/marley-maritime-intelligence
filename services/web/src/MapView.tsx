import {
  type ExpressionSpecification,
  type FilterSpecification,
  type GeoJSONSource,
  Map as MapLibreMap,
  Marker,
  NavigationControl,
  setWorkerUrl,
} from "maplibre-gl";
import "maplibre-gl/dist/maplibre-gl.css";
// MapLibre 6 runs tiling in a separate module worker; let Vite emit it as a hashed asset.
import workerUrl from "maplibre-gl/dist/maplibre-gl-worker.mjs?url";
import { useEffect, useRef } from "react";
import { api, type StationWeather, type TrackPoint, type TrafficDensity, type VesselSummary } from "./api";
import { CATEGORY_COLORS, isUnderWay, vesselCategory } from "./format";
import type { LiveVessels } from "./live";
import { loadPorts, resolvePort } from "./ports";
import type { FlyTarget } from "./Sidebar";
import { compassPoint, conditions, windClass } from "./weather";
import { temperatureColor, WeatherOverlay } from "./weatherOverlay";

// Free vector basemap, no key (OpenFreeMap, OpenStreetMap data). Override with VITE_MAP_STYLE.
const MAP_STYLE = import.meta.env.VITE_MAP_STYLE ?? "https://tiles.openfreemap.org/styles/dark";
const LABEL_FONT = ["Noto Sans Regular"];
const TRACK_HOURS = 6;
const DENSITY_HOURS = 24;
const DENSITY_REFRESH_MS = 5 * 60_000; // the API caches the grid for 5 minutes

/** One hue, the UI accent: transparent where no one sails, brighter where traffic is busier. */
const DENSITY_STOPS: [number, string][] = [
  [0, "rgba(91, 156, 245, 0)"],
  [0.2, "rgba(91, 156, 245, 0.35)"],
  [0.45, "rgba(91, 156, 245, 0.7)"],
  [0.7, "#8fbcff"],
  [1, "#e6f0ff"],
];
/** The legend uses the map's own stops and offsets, transparent start included. */
export const DENSITY_GRADIENT = `linear-gradient(to right, ${DENSITY_STOPS.map(
  ([at, color]) => `${color} ${at * 100}%`,
).join(", ")})`;

/** Density grid as weighted points; log weights keep busy port approaches from hiding the lanes. */
function densityFeatures({ cells, max_vessels }: TrafficDensity): GeoJSON.FeatureCollection {
  const top = Math.log1p(max_vessels) || 1;
  return {
    type: "FeatureCollection",
    features: cells.map(([lon, lat, vessels]) => ({
      type: "Feature",
      geometry: { type: "Point", coordinates: [lon, lat] },
      properties: { w: Math.log1p(vessels) / top },
    })),
  };
}

setWorkerUrl(workerUrl);


type LineFeature = GeoJSON.Feature<GeoJSON.LineString>;

/** Slate-blue basemap: the sea a shade darker than the land, quiet roads and borders, soft labels. */
const BASEMAP = {
  sea: "#37435d",
  land: "#45516d",
  landAlt: "#4a5672",
  ice: "#55617d",
  building: "#3f4b66",
  road: "#53607c",
  roadMajor: "#5e6a87",
  border: "#6b7898",
  label: "#aeb8cc",
  labelStrong: "#c9d1df",
  labelWater: "#7d8aa6",
};

type PaintKey = Parameters<MapLibreMap["setPaintProperty"]>[1];
type PaintValue = Parameters<MapLibreMap["setPaintProperty"]>[2];

/** Recolour the OpenFreeMap dark style in place: paint properties by layer, nothing else changes. */
function tintBasemap(map: MapLibreMap) {
  const paint = (id: string, values: Partial<Record<PaintKey, PaintValue>>) => {
    if (!map.getLayer(id)) return;
    for (const [key, value] of Object.entries(values) as [PaintKey, PaintValue][]) map.setPaintProperty(id, key, value);
  };
  paint("background", { "background-color": BASEMAP.land });
  paint("water", { "fill-color": BASEMAP.sea });
  paint("waterway", { "line-color": BASEMAP.sea });
  for (const id of ["landcover_wood", "landuse_park", "landuse_residential"]) paint(id, { "fill-color": BASEMAP.landAlt });
  for (const id of ["landcover_ice_shelf", "landcover_glacier"]) paint(id, { "fill-color": BASEMAP.ice });
  paint("building", { "fill-color": BASEMAP.building, "fill-outline-color": BASEMAP.building });
  paint("aeroway-area", { "fill-color": BASEMAP.landAlt });
  for (const id of ["road_area_pier"]) paint(id, { "fill-color": BASEMAP.land });
  for (const id of ["road_pier", "highway_path", "highway_minor", "highway_major_subtle", "highway_motorway_subtle",
    "aeroway-taxiway", "aeroway-runway", "railway", "railway_minor", "railway_transit"])
    paint(id, { "line-color": BASEMAP.road });
  for (const id of ["highway_major_casing", "highway_motorway_casing", "aeroway-runway-casing"])
    paint(id, { "line-color": BASEMAP.land });
  for (const id of ["highway_major_inner", "highway_motorway_inner"]) paint(id, { "line-color": BASEMAP.roadMajor });
  for (const id of ["railway_dashline", "railway_minor_dashline", "railway_transit_dashline"])
    paint(id, { "line-color": BASEMAP.land });
  paint("boundary_state", { "line-color": BASEMAP.road });
  for (const id of ["boundary_country_z0-4", "boundary_country_z5-"]) paint(id, { "line-color": BASEMAP.border });
  paint("water_name", { "text-color": BASEMAP.labelWater, "text-halo-color": BASEMAP.sea });
  for (const id of ["highway_name_other", "highway_name_motorway"])
    paint(id, { "text-color": BASEMAP.labelWater, "text-halo-color": BASEMAP.land });
  for (const layer of map.getStyle().layers ?? []) {
    if (!layer.id.startsWith("place_")) continue;
    const strong = layer.id.startsWith("place_country") || layer.id === "place_city_large";
    paint(layer.id, { "text-color": strong ? BASEMAP.labelStrong : BASEMAP.label, "text-halo-color": BASEMAP.land });
  }
}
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
  density: boolean;
  focus: { mmsi: number; at: number } | null;
  stations: StationWeather[];
  windFlow: boolean;
  temperature: boolean;
  fly: FlyTarget | null;
}

export function MapView({ live, selected, onSelect, underWayOnly, density, focus, stations, windFlow, temperature, fly }: Props) {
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
    map.on("style.load", () => tintBasemap(map)); // before the first tiles are drawn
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
      map.addSource("density", { type: "geojson", data: emptyCollection() });

      // First of our layers, so ports, tracks and vessels stay on top of it.
      map.addLayer({
        id: "density",
        type: "heatmap",
        source: "density",
        layout: { visibility: "none" },
        paint: {
          "heatmap-weight": ["get", "w"],
          // Small radii keep the lanes reading as lines rather than blobs.
          "heatmap-radius": ["interpolate", ["exponential", 2], ["zoom"], 4, 5, 8, 12, 12, 36],
          "heatmap-intensity": ["interpolate", ["linear"], ["zoom"], 4, 1.2, 10, 2],
          "heatmap-color": ["interpolate", ["linear"], ["heatmap-density"], ...DENSITY_STOPS.flat()],
          "heatmap-opacity": 0.9,
        },
      });
      map.addLayer({
        id: "ports",
        type: "circle",
        source: "ports",
        paint: {
          // Quiet reference marks: vessels are the subject, ports only orient.
          "circle-radius": ["interpolate", ["linear"], ["zoom"], 4, 1.5, 9, 4],
          "circle-color": "#45516d",
          "circle-stroke-color": "#8a97b0",
          "circle-stroke-width": ["interpolate", ["linear"], ["zoom"], 4, 0.6, 9, 1.2],
          "circle-opacity": ["interpolate", ["linear"], ["zoom"], 4, 0.5, 8, 1],
          "circle-stroke-opacity": ["interpolate", ["linear"], ["zoom"], 4, 0.5, 8, 1],
        },
      });
      map.addLayer({
        id: "port-labels",
        type: "symbol",
        source: "ports",
        minzoom: 6,
        layout: { "text-field": ["get", "name"], "text-font": LABEL_FONT, "text-size": 11, "text-offset": [0, 1.1] },
        paint: { "text-color": "#aeb8cc", "text-halo-color": "#37435d", "text-halo-width": 1.2 },
      });
      map.addLayer({
        id: "destination",
        type: "line",
        source: "destination",
        paint: { "line-color": "#c9d6e8", "line-width": 1.5, "line-dasharray": [2, 2], "line-opacity": 0.7 },
      });
      map.addLayer({
        id: "track",
        type: "line",
        source: "track",
        layout: { "line-join": "round", "line-cap": "round" },
        paint: { "line-color": "#ffb454", "line-width": 2.5 },
      });
      map.addLayer({
        id: "selected",
        type: "circle",
        source: "vessels",
        filter: ["==", ["get", "mmsi"], -1],
        paint: {
          "circle-radius": 13,
          "circle-color": "rgba(255,180,84,0.15)",
          "circle-stroke-color": "#ffb454",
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
          "circle-stroke-color": "#283349",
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
        paint: { "icon-color": categoryColor, "icon-halo-color": "#283349", "icon-halo-width": 1 },
      });
      map.addLayer({
        id: "vessel-labels",
        type: "symbol",
        source: "vessels",
        minzoom: 9,
        layout: { "text-field": ["get", "name"], "text-font": LABEL_FONT, "text-size": 11, "text-offset": [0, 1.2] },
        paint: { "text-color": "#dbe4f0", "text-halo-color": "#283349", "text-halo-width": 1.2 },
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

  // Density heatmap: fetched only while shown, refreshed as the API cache expires.
  useEffect(() => {
    const map = mapRef.current;
    if (!map) return;
    // Vessels fade while the heatmap is shown, so the lanes read through them.
    const show = (visible: boolean) => {
      if (!map.getLayer("density")) return;
      const opacity = visible ? 0.3 : 1;
      map.setLayoutProperty("density", "visibility", visible ? "visible" : "none");
      map.setPaintProperty("vessels-moving", "icon-opacity", opacity);
      map.setPaintProperty("vessels-stopped", "circle-opacity", opacity);
      map.setPaintProperty("vessels-stopped", "circle-stroke-opacity", opacity);
    };
    if (!density) {
      show(false);
      return;
    }
    const abort = new AbortController();
    const load = () =>
      api
        .density(DENSITY_HOURS, abort.signal)
        .then((grid) => {
          (map.getSource("density") as GeoJSONSource | undefined)?.setData(densityFeatures(grid));
          show(true);
        })
        .catch(() => undefined);
    if (ready.current) load();
    else map.once("load", load); // runs after the handler that adds the layers
    const timer = window.setInterval(load, DENSITY_REFRESH_MS);
    return () => {
      abort.abort();
      window.clearInterval(timer);
      map.off("load", load);
    };
  }, [density]);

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

  // Animated weather: interpolated temperature field + wind particles, and a live marker per station.
  const overlay = useRef<WeatherOverlay | null>(null);
  useEffect(() => {
    const map = mapRef.current;
    if (!map) return;
    overlay.current ??= new WeatherOverlay(map, map.getCanvasContainer());
    overlay.current.setStations(stations);
    overlay.current.setModes(windFlow, temperature);
    if (!windFlow && !temperature) return;
    const markers = stations.map((s) => new Marker({ element: stationMarker(s) }).setLngLat([s.lon, s.lat]).addTo(map));
    return () => markers.forEach((m) => m.remove());
  }, [stations, windFlow, temperature]);
  useEffect(
    () => () => {
      overlay.current?.destroy();
      overlay.current = null;
    },
    [],
  );

  useEffect(() => {
    const map = mapRef.current;
    if (fly && map) map.flyTo({ center: [fly.lon, fly.lat], zoom: fly.zoom });
  }, [fly]);

  // The sidebar can collapse: keep the canvas sized to its container.
  useEffect(() => {
    const el = container.current;
    if (!el) return;
    const observer = new ResizeObserver(() => mapRef.current?.resize());
    observer.observe(el);
    return () => observer.disconnect();
  }, []);

  return <div ref={container} className="map" />;
}

/** Station marker: pulsing ring in the wind-class colour, an arrow swaying toward where the wind blows,
 * and a temperature chip coloured on the same scale as the temperature field. */
function stationMarker(station: StationWeather): HTMLElement {
  const c = conditions(station);
  const el = document.createElement("div");
  const cls = c.windSpeed != null ? windClass(c.windSpeed) : "calm";
  el.className = `wx-marker wx-${cls}`;
  const to = c.windFrom != null ? (c.windFrom + 180) % 360 : null;
  // Stronger wind: faster pulse and sway.
  const period = c.windSpeed != null ? Math.max(0.9, 3.2 - c.windSpeed * 0.12) : 3;
  el.style.setProperty("--period", `${period.toFixed(2)}s`);
  if (to != null) el.style.setProperty("--to", `${to}deg`);
  const [r, g, b] = temperatureColor(c.temperature ?? 0);
  const dark = (r * 299 + g * 587 + b * 114) / 1000 < 140;
  el.innerHTML = `
    <span class="wx-pulse"></span>
    <span class="wx-dial">${to != null ? '<span class="wx-arrow"></span>' : ""}</span>
    <span class="wx-chip">
      ${c.temperature != null ? `<b style="background:rgb(${r},${g},${b});color:${dark ? "#fff" : "#0e1726"}">${c.temperature.toFixed(0)}°</b>` : ""}
      ${c.windSpeed != null ? `<span>${c.windSpeed.toFixed(0)} m/s${c.windFrom != null ? ` ${compassPoint(c.windFrom)}` : ""}</span>` : ""}
    </span>`;
  el.title = [
    station.station_id,
    c.temperature != null ? `${c.temperature.toFixed(1)} °C` : null,
    c.windSpeed != null ? `wind ${c.windSpeed.toFixed(1)} m/s${c.windFrom != null ? ` from ${compassPoint(c.windFrom)}` : ""}` : null,
    c.gust != null ? `gusts ${c.gust.toFixed(1)} m/s` : null,
  ]
    .filter(Boolean)
    .join(" · ");
  return el;
}
