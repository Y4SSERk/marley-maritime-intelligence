// Frost (MET Norway) observations: element names -> readable values, Beaufort scale, compass points.

import type { StationWeather } from "./api";

export interface Conditions {
  temperature: number | null;
  windSpeed: number | null; // m/s
  windFrom: number | null; // degrees, the direction the wind blows FROM
  gust: number | null; // m/s
  waveHeight: number | null; // m
  visibility: number | null; // m
  humidity: number | null; // %
  pressure: number | null; // hPa
  precipitation: number | null; // mm
  observedAt: string | null;
}

const ELEMENTS: Record<string, keyof Omit<Conditions, "observedAt">> = {
  air_temperature: "temperature",
  wind_speed: "windSpeed",
  wind_from_direction: "windFrom",
  "max(wind_speed_of_gust PT1H)": "gust",
  "max(wind_speed_of_gust PT10M)": "gust",
  wind_speed_of_gust: "gust",
  sea_surface_wave_significant_height: "waveHeight",
  visibility_in_air_horizontal: "visibility",
  relative_humidity: "humidity",
  air_pressure_at_sea_level: "pressure",
  "sum(precipitation_amount PT1H)": "precipitation",
};

const empty = (): Conditions => ({
  temperature: null,
  windSpeed: null,
  windFrom: null,
  gust: null,
  waveHeight: null,
  visibility: null,
  humidity: null,
  pressure: null,
  precipitation: null,
  observedAt: null,
});

export function conditions(station: StationWeather): Conditions {
  const c = empty();
  for (const o of station.observations) {
    const key = ELEMENTS[o.element];
    if (key && o.value != null && c[key] == null) c[key] = o.value;
    if (!c.observedAt || o.observed_at > c.observedAt) c.observedAt = o.observed_at;
  }
  return c;
}

/** Nearest stations merged: each value from the closest station that reports it. */
export function mergedConditions(stations: StationWeather[]): Conditions {
  const c = empty();
  for (const s of stations) {
    const one = conditions(s);
    for (const key of Object.keys(c) as (keyof Conditions)[]) {
      if (c[key] == null && one[key] != null) (c as unknown as Record<string, unknown>)[key] = one[key];
    }
  }
  return c;
}

const BEAUFORT = [0.5, 1.6, 3.4, 5.5, 8.0, 10.8, 13.9, 17.2, 20.8, 24.5, 28.5, 32.7];
const BEAUFORT_NAMES = [
  "Calm",
  "Light air",
  "Light breeze",
  "Gentle breeze",
  "Moderate breeze",
  "Fresh breeze",
  "Strong breeze",
  "Near gale",
  "Gale",
  "Strong gale",
  "Storm",
  "Violent storm",
  "Hurricane",
];

export function beaufort(ms: number): { force: number; name: string } {
  let force = BEAUFORT.findIndex((limit) => ms < limit);
  if (force < 0) force = 12;
  return { force, name: BEAUFORT_NAMES[force] };
}

/** Same classes as Gold (pipelines/transform/rules.py WIND_CLASSES). */
export type WindClass = "calm" | "moderate" | "strong" | "gale";
export function windClass(ms: number): WindClass {
  if (ms <= 5.5) return "calm";
  if (ms <= 10.8) return "moderate";
  if (ms <= 17.2) return "strong";
  return "gale";
}

/** Status palette (good / warning / serious / critical): wind as an operational state. */
export const WIND_CLASS_COLORS: Record<WindClass, string> = {
  calm: "#0aac23",
  moderate: "#fbb315",
  strong: "#f18a59",
  gale: "#dc3c3d",
};

const POINTS = ["N", "NNE", "NE", "ENE", "E", "ESE", "SE", "SSE", "S", "SSW", "SW", "WSW", "W", "WNW", "NW", "NNW"];
export function compassPoint(deg: number): string {
  return POINTS[Math.round((((deg % 360) + 360) % 360) / 22.5) % 16];
}

export function distanceKm(a: { lat: number; lon: number }, b: { lat: number; lon: number }): number {
  const rad = Math.PI / 180;
  const dLat = (b.lat - a.lat) * rad;
  const dLon = (b.lon - a.lon) * rad;
  const h = Math.sin(dLat / 2) ** 2 + Math.cos(a.lat * rad) * Math.cos(b.lat * rad) * Math.sin(dLon / 2) ** 2;
  return 6371 * 2 * Math.asin(Math.sqrt(h));
}
