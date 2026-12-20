import { describe, expect, it } from "vitest";
import type { StationWeather } from "../api";
import { beaufort, compassPoint, conditions, distanceKm, mergedConditions, windClass } from "../weather";

const station = (id: string, observations: [string, number | null, string][]): StationWeather => ({
  station_id: id,
  lat: 60,
  lon: 5,
  distance_km: null,
  observations: observations.map(([element, value, observed_at]) => ({ element, value, unit: null, observed_at })),
});

describe("conditions", () => {
  it("maps Frost elements, keeps the first value and the newest time", () => {
    const c = conditions(
      station("A", [
        ["wind_speed", 7.5, "2026-12-20T11:00:00Z"],
        ["max(wind_speed_of_gust PT1H)", 12, "2026-12-20T12:00:00Z"],
        ["wind_speed_of_gust", 99, "2026-12-20T10:00:00Z"],
        ["air_temperature", null, "2026-12-20T10:00:00Z"],
        ["unknown_element", 1, "2026-12-20T09:00:00Z"],
      ]),
    );
    expect(c.windSpeed).toBe(7.5);
    expect(c.gust).toBe(12);
    expect(c.temperature).toBeNull();
    expect(c.observedAt).toBe("2026-12-20T12:00:00Z");
  });

  it("merges stations closest first, filling only what is missing", () => {
    const merged = mergedConditions([
      station("near", [["wind_speed", 5, "2026-12-20T12:00:00Z"]]),
      station("far", [
        ["wind_speed", 20, "2026-12-20T12:00:00Z"],
        ["sea_surface_wave_significant_height", 1.5, "2026-12-20T12:00:00Z"],
      ]),
    ]);
    expect(merged.windSpeed).toBe(5);
    expect(merged.waveHeight).toBe(1.5);
  });
});

describe("scales", () => {
  it("Beaufort force and name", () => {
    expect(beaufort(0.2)).toEqual({ force: 0, name: "Calm" });
    expect(beaufort(9)).toEqual({ force: 5, name: "Fresh breeze" });
    expect(beaufort(40)).toEqual({ force: 12, name: "Hurricane" });
  });

  it("wind classes match Gold's", () => {
    expect([5.5, 5.6, 10.8, 17.2, 17.3].map(windClass)).toEqual(["calm", "moderate", "moderate", "strong", "gale"]);
  });

  it("compass points wrap around", () => {
    expect(compassPoint(0)).toBe("N");
    expect(compassPoint(359)).toBe("N");
    expect(compassPoint(-90)).toBe("W");
    expect(compassPoint(200)).toBe("SSW");
  });

  it("great-circle distance", () => {
    expect(distanceKm({ lat: 60.39, lon: 5.32 }, { lat: 59.91, lon: 10.75 })).toBeCloseTo(305, -1); // Bergen-Oslo
    expect(distanceKm({ lat: 60, lon: 5 }, { lat: 60, lon: 5 })).toBe(0);
  });
});

describe("temperature colours", async () => {
  const { temperatureColor, TEMPERATURE_GRADIENT } = await import("../weatherOverlay");

  it("clamps at the ends and interpolates between stops", () => {
    expect(temperatureColor(-40)).toEqual([14, 61, 126]);
    expect(temperatureColor(40)).toEqual([150, 20, 40]);
    expect(temperatureColor(0)).toEqual([128, 137, 151]); // neutral grey at 0 °C
    expect(temperatureColor(1.5)).toEqual([186, 151, 141]); // halfway from 0 °C to 3 °C
  });

  it("legend gradient spans the scale", () => {
    expect(TEMPERATURE_GRADIENT.startsWith("linear-gradient(90deg, rgb(14,61,126) 0%")).toBe(true);
    expect(TEMPERATURE_GRADIENT.endsWith("rgb(150,20,40) 100%)")).toBe(true);
  });
});
