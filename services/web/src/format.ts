// Display helpers: ship types, times and durations.

export type VesselCategory =
  | "cargo"
  | "tanker"
  | "passenger"
  | "high_speed"
  | "fishing"
  | "service"
  | "leisure"
  | "other";

// Stepped for a dark map and dark panels: each clears 3:1 against #0e1726.
export const CATEGORY_COLORS: Record<VesselCategory, string> = {
  cargo: "#4cb35a",
  tanker: "#ee6058",
  passenger: "#5b9cf5",
  high_speed: "#2fc6d6",
  fishing: "#eaa23f",
  service: "#b07ee0",
  leisure: "#ea76b0",
  other: "#8e9aab",
};

/** AIS ship type -> group. Same rule as pipelines/transform/rules.py vessel_type ("unknown" shows as other). */
export function vesselCategory(shipType: number | null): VesselCategory {
  if (shipType == null) return "other";
  if (shipType === 30) return "fishing";
  if (shipType === 36 || shipType === 37) return "leisure";
  if (shipType >= 40 && shipType <= 49) return "high_speed";
  if (shipType === 31 || shipType === 32 || shipType === 52 || (shipType >= 50 && shipType <= 59)) return "service";
  if (shipType >= 60 && shipType <= 69) return "passenger";
  if (shipType >= 70 && shipType <= 79) return "cargo";
  if (shipType >= 80 && shipType <= 89) return "tanker";
  return "other";
}

const NAV_STATUS = [
  "Under way using engine",
  "At anchor",
  "Not under command",
  "Restricted manoeuvrability",
  "Constrained by draught",
  "Moored",
  "Aground",
  "Engaged in fishing",
  "Under way sailing",
];

export function navStatusLabel(status: number | null): string | null {
  return status != null ? (NAV_STATUS[status] ?? null) : null;
}

/** Same rule as the API (queries.is_under_way). */
export function isUnderWay(sog: number | null, navStatus: number | null): boolean {
  return (sog ?? 0) >= 0.5 && navStatus !== 1 && navStatus !== 5 && navStatus !== 6;
}

const timeFormat = new Intl.DateTimeFormat("en-GB", {
  weekday: "short",
  day: "numeric",
  month: "short",
  hour: "2-digit",
  minute: "2-digit",
});

export function formatTime(iso: string | null): string {
  return iso ? timeFormat.format(new Date(iso)) : "–";
}

export function formatDuration(minutes: number): string {
  const sign = minutes < 0 ? "-" : "";
  const total = Math.round(Math.abs(minutes));
  const days = Math.floor(total / 1440);
  const hours = Math.floor((total % 1440) / 60);
  const mins = total % 60;
  if (days) return `${sign}${days} d ${hours} h`;
  if (hours) return `${sign}${hours} h ${mins} min`;
  return `${sign}${mins} min`;
}

/** "in 2 h 5 min" / "12 min ago" relative to now. */
export function relative(iso: string | null, now = Date.now()): string {
  if (!iso) return "";
  const minutes = (new Date(iso).getTime() - now) / 60_000;
  if (Math.abs(minutes) < 1) return "now";
  return minutes > 0 ? `in ${formatDuration(minutes)}` : `${formatDuration(-minutes)} ago`;
}

export function ago(iso: string, now = Date.now()): string {
  const seconds = Math.max(0, Math.round((now - new Date(iso).getTime()) / 1000));
  return seconds < 60 ? `${seconds} s ago` : `${formatDuration(seconds / 60)} ago`;
}
