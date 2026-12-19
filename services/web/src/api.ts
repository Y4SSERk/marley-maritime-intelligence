// Types and calls for the MARLEY API (services/api/app/schemas.py is the source of truth).

export interface VesselSummary {
  mmsi: number;
  ts: string;
  lat: number;
  lon: number;
  sog: number | null;
  cog: number | null;
  heading: number | null;
  nav_status: number | null;
  received_at: string;
  name: string | null;
  ship_type: number | null;
  destination: string | null;
  ais_eta: string | null;
  eta_predicted: string | null;
  minutes_remaining: number | null;
  destination_port_id: string | null;
  predicted_at: string | null;
}

export interface VesselStatic {
  imo: number | null;
  call_sign: string | null;
  name: string | null;
  ship_type: number | null;
  length: number | null;
  beam: number | null;
  draught: number | null;
  destination: string | null;
  ais_eta: string | null;
  updated_at: string;
}

export interface EtaPrediction {
  mmsi: number;
  predicted_at: string;
  destination_port_id: string | null;
  eta_predicted: string | null;
  minutes_remaining: number | null;
  ais_eta: string | null;
  ais_eta_minus_predicted_min: number | null;
  model_name: string | null;
  model_version: string | null;
  factors: Record<string, unknown> | null;
}

export interface VesselDetail {
  mmsi: number;
  static: VesselStatic | null;
  prediction: EtaPrediction | null;
}

export interface TrackPoint {
  ts: string;
  lat: number;
  lon: number;
}

export interface Port {
  port_id: string;
  name: string;
  lat: number;
  lon: number;
  aliases: string[];
}

export interface TrafficDensity {
  hours: number;
  max_vessels: number;
  cells: [lon: number, lat: number, vessels: number][];
}

export interface WeatherObservation {
  element: string;
  value: number | null;
  unit: string | null;
  observed_at: string;
}

export interface StationWeather {
  station_id: string;
  lat: number;
  lon: number;
  distance_km: number | null;
  observations: WeatherObservation[];
}

export interface ExpectedArrival {
  mmsi: number;
  name: string | null;
  eta_predicted: string | null;
  minutes_remaining: number | null;
  ais_eta: string | null;
  predicted_at: string;
}

export interface PortArrivals {
  port: Port;
  expected: ExpectedArrival[];
  recent: { mmsi: number; name: string | null; arrived_at: string }[];
}

export interface ChatResponse {
  answer: string;
  conversation_id: string;
  sources: string[];
}

export type LiveMessage =
  | { type: "snapshot"; vessels: VesselSummary[] }
  | { type: "update"; vessels: VesselSummary[]; removed: number[] };

export class ApiError extends Error {
  constructor(
    readonly status: number,
    message: string,
  ) {
    super(message);
  }
}

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const headers = init?.body ? { "Content-Type": "application/json" } : undefined;
  const response = await fetch(path, { ...init, headers });
  if (!response.ok) {
    const body = await response.json().catch(() => null);
    const detail = typeof body?.detail === "string" ? body.detail : response.statusText;
    throw new ApiError(response.status, detail);
  }
  return response.json() as Promise<T>;
}

export const api = {
  vessel: (mmsi: number, signal?: AbortSignal) => request<VesselDetail>(`/vessels/${mmsi}`, { signal }),
  track: (mmsi: number, hours: number, signal?: AbortSignal) =>
    request<TrackPoint[]>(`/vessels/${mmsi}/track?hours=${hours}`, { signal }),
  ports: () => request<Port[]>("/ports"),
  density: (hours: number, signal?: AbortSignal) =>
    request<TrafficDensity>(`/traffic/density?hours=${hours}`, { signal }),
  weatherStations: (signal?: AbortSignal) => request<StationWeather[]>("/weather/stations", { signal }),
  weatherNear: (lat: number, lon: number, radiusKm: number, signal?: AbortSignal) =>
    request<StationWeather[]>(`/weather/latest?lat=${lat}&lon=${lon}&radius_km=${radiusKm}`, { signal }),
  arrivals: (port: string, signal?: AbortSignal) =>
    request<PortArrivals>(`/ports/${encodeURIComponent(port)}/arrivals?hours_ahead=48&hours_back=24`, { signal }),
  chat: (message: string, conversationId: string | null) =>
    request<ChatResponse>("/agent/chat", {
      method: "POST",
      body: JSON.stringify({ message, conversation_id: conversationId }),
    }),
};

export function liveUrl(): string {
  const scheme = location.protocol === "https:" ? "wss" : "ws";
  return `${scheme}://${location.host}/ws/live`;
}
