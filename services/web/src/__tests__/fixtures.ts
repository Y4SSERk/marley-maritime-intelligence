import type { VesselSummary } from "../api";

export const NOW = Date.parse("2026-12-20T12:00:00Z");
export const at = (minutes: number) => new Date(NOW + minutes * 60_000).toISOString();

export function vessel(mmsi: number, extra: Partial<VesselSummary> = {}): VesselSummary {
  return {
    mmsi,
    ts: at(0),
    lat: 60,
    lon: 5,
    sog: 12,
    cog: 45,
    heading: 44,
    nav_status: 0,
    received_at: at(0),
    name: `VESSEL ${mmsi}`,
    ship_type: 70,
    destination: null,
    ais_eta: null,
    eta_predicted: null,
    minutes_remaining: null,
    destination_port_id: null,
    predicted_at: null,
    ...extra,
  };
}
