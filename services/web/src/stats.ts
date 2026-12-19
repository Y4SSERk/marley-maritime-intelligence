// Fleet statistics derived from the live vessel map (no extra API calls).

import type { VesselSummary } from "./api";
import { isUnderWay, type VesselCategory, vesselCategory } from "./format";

export interface FleetStats {
  total: number;
  underWay: number;
  moored: number;
  anchored: number;
  withDestination: number;
  withPrediction: number;
  avgSpeed: number | null; // knots, vessels under way
  maxSpeed: number | null;
  categories: Record<VesselCategory, number>;
  navStatus: { label: string; count: number }[];
  speedBins: { label: string; count: number }[];
  arrivalsByHour: { hour: number; count: number; marley: number; ais: number; at: number }[]; // next 24 h
  arriving6h: number;
  arriving24h: number;
  destinations: { key: string; count: number }[];
  etaGaps: { label: string; count: number; side: -1 | 0 | 1 }[]; // AIS ETA minus MARLEY ETA
  medianAbsGapMin: number | null; // typical |crew ETA - MARLEY ETA|; median, so a few stale crew ETAs do not dominate
  upcoming: (VesselSummary & { eta: string; source: "marley" | "ais" })[];
  withAisEta: number;
  freshPredictionsPct: number | null; // predictions computed in the last 15 min
}

const SPEED_EDGES = [0.5, 3, 6, 9, 12, 15, 18, 21];
export const PREDICTION_MAX_AGE_MS = 30 * 60_000; // older: the voyage it was made for has ended
const GAP_BINS: { label: string; lo: number; hi: number; side: -1 | 0 | 1 }[] = [
  { label: "< −6 h", lo: -Infinity, hi: -360, side: -1 },
  { label: "−6…−3", lo: -360, hi: -180, side: -1 },
  { label: "−3…−1", lo: -180, hi: -60, side: -1 },
  { label: "±1 h", lo: -60, hi: 60, side: 0 },
  { label: "1…3", lo: 60, hi: 180, side: 1 },
  { label: "3…6", lo: 180, hi: 360, side: 1 },
  { label: "> 6 h", lo: 360, hi: Infinity, side: 1 },
];

const NAV_GROUPS: [string, (v: VesselSummary) => boolean][] = [
  ["Under way", (v) => isUnderWay(v.sog, v.nav_status)],
  ["Moored", (v) => v.nav_status === 5],
  ["At anchor", (v) => v.nav_status === 1],
  ["Fishing", (v) => v.nav_status === 7],
  ["Restricted", (v) => v.nav_status === 2 || v.nav_status === 3 || v.nav_status === 4],
];

export function fleetStats(vessels: Iterable<VesselSummary>, now = Date.now()): FleetStats {
  const categories = {
    cargo: 0,
    tanker: 0,
    passenger: 0,
    high_speed: 0,
    fishing: 0,
    service: 0,
    leisure: 0,
    other: 0,
  } as Record<VesselCategory, number>;
  const nav = new Map<string, number>(NAV_GROUPS.map(([label]) => [label, 0]));
  nav.set("Stationary / other", 0);
  const speedCounts = new Array(SPEED_EDGES.length).fill(0) as number[];
  const hourMarley = new Array(24).fill(0) as number[];
  const hourAis = new Array(24).fill(0) as number[];
  const gapCounts = new Array(GAP_BINS.length).fill(0) as number[];
  const destinations = new Map<string, number>();
  const upcoming: (FleetStats["upcoming"][number] & { etaMs: number })[] = [];
  const gaps: number[] = []; // |crew ETA - MARLEY ETA| in minutes, per vessel with both
  let total = 0,
    underWay = 0,
    moored = 0,
    anchored = 0,
    withDestination = 0,
    withPrediction = 0,
    speedSum = 0,
    maxSpeed = 0,
    arriving6h = 0,
    arriving24h = 0,
    fresh = 0,
    withAisEta = 0;

  for (const v of vessels) {
    total++;
    categories[vesselCategory(v.ship_type)]++;
    const moving = isUnderWay(v.sog, v.nav_status);
    if (moving) {
      underWay++;
      const sog = v.sog ?? 0;
      speedSum += sog;
      maxSpeed = Math.max(maxSpeed, sog);
      let bin = SPEED_EDGES.findIndex((edge, i) => sog >= edge && (i === SPEED_EDGES.length - 1 || sog < SPEED_EDGES[i + 1]));
      if (bin < 0) bin = 0;
      speedCounts[bin]++;
    }
    if (v.nav_status === 5) moored++;
    if (v.nav_status === 1) anchored++;
    const group = NAV_GROUPS.find(([, test]) => test(v));
    const key = group ? group[0] : "Stationary / other";
    nav.set(key, (nav.get(key) ?? 0) + 1);

    if (v.destination?.trim()) withDestination++;
    // MARLEY's prediction when there is one, else the crew-typed AIS ETA (only for a vessel with a destination).
    const aisFuture = v.ais_eta && v.destination?.trim() ? new Date(v.ais_eta).getTime() : null;
    const aisUsable = aisFuture != null && aisFuture > now - 30 * 60_000 && aisFuture < now + 14 * 86_400_000;
    if (aisUsable) withAisEta++;
    // The scorer refreshes a vessel's prediction every few minutes while it is under way and stops once it
    // is in port, so an old prediction belongs to a finished voyage: fall back to the crew ETA then.
    const predictedAt = v.predicted_at ? new Date(v.predicted_at).getTime() : 0;
    const live = !!v.eta_predicted && now - predictedAt < PREDICTION_MAX_AGE_MS;
    const source = live ? "marley" : aisUsable ? "ais" : null;
    if (source) {
      const etaIso = (source === "marley" ? v.eta_predicted : v.ais_eta)!;
      const eta = new Date(etaIso).getTime();
      const minutes = (eta - now) / 60_000;
      if (minutes >= 0 && minutes < 24 * 60) {
        (source === "marley" ? hourMarley : hourAis)[Math.floor(minutes / 60)]++;
        arriving24h++;
        if (minutes < 360) arriving6h++;
      }
      if (minutes >= 0) upcoming.push({ ...v, eta: etaIso, source, etaMs: eta });
      if (minutes >= -30 && minutes < 7 * 1440) {
        const dest = v.destination_port_id ?? v.destination?.trim().toUpperCase();
        if (dest) destinations.set(dest, (destinations.get(dest) ?? 0) + 1);
      }
    }
    if (live) {
      withPrediction++;
      const eta = new Date(v.eta_predicted!).getTime();
      if (now - predictedAt < 15 * 60_000) fresh++;
      if (aisUsable) {
        const gap = (aisFuture - eta) / 60_000;
        // Crew ETAs that are days off are stale entries, not a disagreement worth plotting.
        if (Math.abs(gap) < 7 * 1440) {
          gapCounts[GAP_BINS.findIndex((b) => gap >= b.lo && gap < b.hi)]++;
          gaps.push(Math.abs(gap));
        }
      }
    }
  }

  upcoming.sort((a, b) => a.etaMs - b.etaMs);
  gaps.sort((a, b) => a - b);
  const startHour = Math.floor(now / 3_600_000) * 3_600_000;
  return {
    total,
    underWay,
    moored,
    anchored,
    withDestination,
    withPrediction,
    avgSpeed: underWay ? speedSum / underWay : null,
    maxSpeed: underWay ? maxSpeed : null,
    categories,
    navStatus: [...nav].map(([label, count]) => ({ label, count })),
    speedBins: SPEED_EDGES.map((edge, i) => ({
      label: i === SPEED_EDGES.length - 1 ? `${edge}+` : `${edge === 0.5 ? 0 : edge}–${SPEED_EDGES[i + 1]}`,
      count: speedCounts[i],
    })),
    arrivalsByHour: hourMarley.map((marley, hour) => ({
      hour,
      marley,
      ais: hourAis[hour],
      count: marley + hourAis[hour],
      at: startHour + (hour + 1) * 3_600_000,
    })),
    withAisEta,
    arriving6h,
    arriving24h,
    destinations: [...destinations]
      .map(([key, count]) => ({ key, count }))
      .sort((a, b) => b.count - a.count),
    etaGaps: GAP_BINS.map((b, i) => ({ label: b.label, count: gapCounts[i], side: b.side })),
    medianAbsGapMin: gaps.length ? gaps[Math.floor(gaps.length / 2)] : null,
    upcoming: upcoming.slice(0, 40).map(({ etaMs: _, ...v }) => v),
    freshPredictionsPct: withPrediction ? (fresh / withPrediction) * 100 : null,
  };
}
