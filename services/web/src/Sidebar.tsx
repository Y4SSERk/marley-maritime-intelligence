// Dashboard sidebar: three quiet views (Traffic, Arrivals, Weather). Each opens with a row of key figures,
// then a few sections, separated by space and hairlines rather than boxed into cards.

import { type ReactNode, useEffect, useMemo, useState } from "react";
import { api, type Port, type PortArrivals, type StationWeather, type TrafficDensity } from "./api";
import { BarList, Columns, Composition, Sparkline, WindCompass } from "./charts";
import { CATEGORY_COLORS, formatDuration, formatTime, relative, type VesselCategory, vesselCategory } from "./format";
import type { LiveVessels } from "./live";
import { loadPorts, resolvePort } from "./ports";
import { fleetStats } from "./stats";
import {
  beaufort,
  compassPoint,
  type Conditions,
  conditions,
  distanceKm,
  mergedConditions,
  WIND_CLASS_COLORS,
  windClass,
} from "./weather";

type Tab = "traffic" | "arrivals" | "weather";
type Stats = ReturnType<typeof fleetStats>;

export interface FlyTarget {
  lon: number;
  lat: number;
  zoom: number;
  at: number;
}

interface Props {
  live: LiveVessels;
  stations: StationWeather[];
  collapsed: boolean;
  onToggle: () => void;
  onSelectVessel: (mmsi: number) => void;
  onFly: (target: FlyTarget) => void;
}

const CATEGORY_LABELS: Record<VesselCategory, string> = {
  cargo: "Cargo",
  tanker: "Tanker",
  passenger: "Passenger",
  high_speed: "High-speed",
  fishing: "Fishing",
  service: "Service",
  leisure: "Leisure",
  other: "Other",
};

const ACCENT = "#5b9cf5";
const fmt = (n: number) => n.toLocaleString("en");
const pct = (part: number, whole: number) => (whole ? `${Math.round((part / whole) * 100)}%` : "–");

/** Re-render at most every `ms` while live messages keep arriving. */
function useThrottled(live: LiveVessels, ms: number): number {
  const [version, setVersion] = useState(0);
  useEffect(() => {
    let pending = false;
    let timer: number | undefined;
    const unsubscribe = live.subscribe(() => {
      if (pending) return;
      pending = true;
      timer = window.setTimeout(() => {
        pending = false;
        setVersion((v) => v + 1);
      }, ms);
    });
    return () => {
      unsubscribe();
      window.clearTimeout(timer);
    };
  }, [live, ms]);
  return version;
}

function nearestPort(ports: Port[], at: { lat: number; lon: number }): { port?: Port; km: number } {
  let port: Port | undefined;
  let km = Infinity;
  for (const p of ports) {
    const d = distanceKm(at, p);
    if (d < km) {
      km = d;
      port = p;
    }
  }
  return { port, km };
}

const GUST_PORT_KM = 30; // name a port only when the station is that close to it

/** "near Bergen" when the station is close to a port, else its station id. */
function gustPlace(ports: Port[], station: StationWeather): string {
  const { port, km } = nearestPort(ports, station);
  return port && km <= GUST_PORT_KM ? `near ${port.name}` : `station ${station.station_id}`;
}

function conditionsNear(stations: StationWeather[], at: { lat: number; lon: number }, radiusKm: number) {
  const near = stations
    .map((s) => ({ s, d: distanceKm(at, s) }))
    .filter((x) => x.d <= radiusKm)
    .sort((a, b) => a.d - b.d)
    .map((x) => x.s);
  return { conditions: near.length ? mergedConditions(near) : null, count: near.length };
}

export function Sidebar({ live, stations, collapsed, onToggle, onSelectVessel, onFly }: Props) {
  const [tab, setTab] = useState<Tab>("traffic");
  const [ports, setPorts] = useState<Port[]>([]);
  const [portId, setPortId] = useState<string | null>(null);
  const version = useThrottled(live, 1500);
  // eslint-disable-next-line react-hooks/exhaustive-deps
  const stats = useMemo(() => fleetStats(live.vessels.values()), [version, live]);
  const [history, setHistory] = useState<{ t: number; v: number }[]>([]);

  useEffect(() => {
    loadPorts()
      .then(setPorts)
      .catch(() => undefined);
  }, []);

  // Vessels under way over this session, sampled every 15 s.
  useEffect(() => {
    const sample = () => {
      if (live.status !== "live" || !live.vessels.size) return;
      const s = fleetStats(live.vessels.values());
      setHistory((h) => [...h.slice(-239), { t: Date.now(), v: s.underWay }]);
    };
    const first = window.setTimeout(sample, 2000);
    const timer = window.setInterval(sample, 15_000);
    return () => {
      window.clearTimeout(first);
      window.clearInterval(timer);
    };
  }, [live]);

  // Default port: the busiest destination, else Bergen.
  const busiest = stats.destinations.find((d) => resolvePort(d.key, d.key))?.key;
  const activePort =
    ports.find((p) => p.port_id === portId) ??
    (busiest ? resolvePort(busiest, busiest) : undefined) ??
    ports.find((p) => p.port_id === "NOBGO") ??
    ports[0];

  function choosePort(id: string) {
    setPortId(id);
    const port = ports.find((p) => p.port_id === id);
    if (port) onFly({ lon: port.lon, lat: port.lat, zoom: 9.5, at: Date.now() });
  }

  if (collapsed) {
    return (
      <aside className="sidebar collapsed" aria-label="Dashboard (collapsed)">
        <button className="icon-btn" onClick={onToggle} aria-label="Show dashboard" title="Show dashboard">
          <Chevron dir="right" />
        </button>
        <dl className="rail">
          <div>
            <dd>{fmt(stats.total)}</dd>
            <dt>vessels</dt>
          </div>
          <div>
            <dd>{fmt(stats.underWay)}</dd>
            <dt>under way</dt>
          </div>
          <div>
            <dd>{fmt(stats.arriving24h)}</dd>
            <dt>due 24 h</dt>
          </div>
        </dl>
      </aside>
    );
  }

  return (
    <aside className="sidebar" aria-label="Dashboard">
      <div className="sidebar-head">
        <nav className="tabs" role="tablist" aria-label="Dashboard views">
          {(
            [
              ["traffic", "Traffic"],
              ["arrivals", "Arrivals"],
              ["weather", "Weather"],
            ] as [Tab, string][]
          ).map(([id, label]) => (
            <button key={id} role="tab" aria-selected={tab === id} onClick={() => setTab(id)}>
              {label}
            </button>
          ))}
        </nav>
        <button className="icon-btn" onClick={onToggle} aria-label="Hide dashboard" title="Hide dashboard">
          <Chevron dir="left" />
        </button>
      </div>
      <div className="sidebar-body" key={tab}>
        {tab === "traffic" && <TrafficTab stats={stats} history={history} ports={ports} onFly={onFly} />}
        {tab === "arrivals" && (
          <ArrivalsTab
            stats={stats}
            ports={ports}
            activePort={activePort}
            onPort={choosePort}
            onSelectVessel={onSelectVessel}
          />
        )}
        {tab === "weather" && (
          <WeatherTab stations={stations} ports={ports} activePort={activePort} onPort={choosePort} />
        )}
      </div>
    </aside>
  );
}

function Chevron({ dir }: { dir: "left" | "right" }) {
  return (
    <svg viewBox="0 0 16 16" width="16" height="16" aria-hidden>
      <path
        d={dir === "left" ? "M10 3.5 5.5 8l4.5 4.5" : "M6 3.5 10.5 8 6 12.5"}
        fill="none"
        stroke="currentColor"
        strokeWidth="1.6"
        strokeLinecap="round"
        strokeLinejoin="round"
      />
    </svg>
  );
}

/** The figures that open each view. */
function Figures({ items }: { items: { label: string; value: string; note?: string }[] }) {
  return (
    <dl className="figures">
      {items.map((f) => (
        <div key={f.label}>
          <dt>{f.label}</dt>
          <dd>{f.value}</dd>
          {f.note && <dd className="note">{f.note}</dd>}
        </div>
      ))}
    </dl>
  );
}

function Section({ title, aside, children }: { title: string; aside?: ReactNode; children: ReactNode }) {
  return (
    <section className="section">
      <header>
        <h2>{title}</h2>
        {aside && <div className="section-aside">{aside}</div>}
      </header>
      {children}
    </section>
  );
}

function PortSelect({ ports, value, onChange }: { ports: Port[]; value?: string; onChange: (id: string) => void }) {
  return (
    <select className="select" value={value ?? ""} onChange={(e) => onChange(e.target.value)} aria-label="Port">
      {ports.map((p) => (
        <option key={p.port_id} value={p.port_id}>
          {p.name}
        </option>
      ))}
    </select>
  );
}

// ------------------------------------------------------------------ Traffic

function TrafficTab({
  stats,
  history,
  ports,
  onFly,
}: {
  stats: Stats;
  history: { t: number; v: number }[];
  ports: Port[];
  onFly: (t: FlyTarget) => void;
}) {
  const [density, setDensity] = useState<TrafficDensity | null>(null);

  useEffect(() => {
    const abort = new AbortController();
    const load = () =>
      api
        .density(24, abort.signal)
        .then(setDensity)
        .catch(() => undefined);
    load();
    const timer = window.setInterval(load, 5 * 60_000);
    return () => {
      abort.abort();
      window.clearInterval(timer);
    };
  }, []);

  const hotspots = useMemo(
    () =>
      density
        ? [...density.cells]
            .sort((a, b) => b[2] - a[2])
            .slice(0, 5)
            .map(([lon, lat, vessels]) => ({ lon, lat, vessels, ...nearestPort(ports, { lat, lon }) }))
        : [],
    [density, ports],
  );

  const mix = (Object.entries(stats.categories) as [VesselCategory, number][])
    .filter(([, n]) => n > 0)
    .map(([category, value]) => ({ label: CATEGORY_LABELS[category], value, color: CATEGORY_COLORS[category] }))
    .sort((a, b) => b.value - a.value);

  return (
    <>
      <Figures
        items={[
          { label: "Vessels", value: fmt(stats.total), note: "seen in the last 30 min" },
          { label: "Under way", value: fmt(stats.underWay), note: `${pct(stats.underWay, stats.total)} of the fleet` },
          { label: "Moored", value: fmt(stats.moored), note: `${fmt(stats.anchored)} at anchor` },
          {
            label: "Average speed",
            value: stats.avgSpeed != null ? `${stats.avgSpeed.toFixed(1)} kn` : "–",
            note: "vessels under way",
          },
        ]}
      />

      {history.length > 1 && (
        <Section title="Under way this session">
          <Sparkline points={history.map((h) => ({ t: h.t, v: h.v }))} color={ACCENT} format={fmt} />
        </Section>
      )}

      <Section title="Fleet by type">
        <Composition data={mix} />
      </Section>

      <Section title="Speed of vessels under way" aside="knots">
        <Columns
          data={stats.speedBins.map((b) => ({ label: b.label, value: b.count, hint: `at ${b.label} kn` }))}
          color={ACCENT}
          unit=" vessels"
        />
      </Section>

      <Section title="Busiest waters" aside="last 24 h">
        {density ? (
          <ol className="rows">
            {hotspots.map((h, i) => (
              <li key={i}>
                <button className="row" onClick={() => onFly({ lon: h.lon, lat: h.lat, zoom: 11, at: Date.now() })}>
                  <span className="row-main">
                    {h.port?.name ?? `${h.lat.toFixed(2)}, ${h.lon.toFixed(2)}`}
                    {h.port && <span className="row-sub">{h.km < 1 ? "in port" : `${h.km.toFixed(0)} km away`}</span>}
                  </span>
                  <span className="row-value">{h.vessels} vessels</span>
                </button>
              </li>
            ))}
          </ol>
        ) : (
          <p className="empty">Loading traffic density…</p>
        )}
      </Section>
    </>
  );
}

// ------------------------------------------------------------------ Arrivals

function ArrivalsTab({
  stats,
  ports,
  activePort,
  onPort,
  onSelectVessel,
}: {
  stats: Stats;
  ports: Port[];
  activePort: Port | undefined;
  onPort: (id: string) => void;
  onSelectVessel: (mmsi: number) => void;
}) {
  const [arrivals, setArrivals] = useState<PortArrivals | null>(null);
  const [arrivalsFailed, setArrivalsFailed] = useState(false);
  const portId = activePort?.port_id;

  useEffect(() => {
    if (!portId) return;
    const abort = new AbortController();
    setArrivals(null);
    setArrivalsFailed(false);
    const load = () =>
      api
        .arrivals(portId, abort.signal)
        .then((data) => {
          setArrivals(data);
          setArrivalsFailed(false);
        })
        .catch(() => {
          if (!abort.signal.aborted) setArrivalsFailed(true); // show "–", not a loading mark; retried every minute
        });
    load();
    const timer = window.setInterval(load, 60_000);
    return () => {
      abort.abort();
      window.clearInterval(timer);
    };
  }, [portId]);

  // Group free-text AIS destinations by the reference port they resolve to.
  const topPorts = useMemo(() => {
    const byPort = new Map<string, { label: string; value: number; id: string }>();
    for (const d of stats.destinations) {
      const port = resolvePort(d.key, d.key);
      if (!port) continue;
      const row = byPort.get(port.port_id) ?? { label: port.name, value: 0, id: port.port_id };
      row.value += d.count;
      byPort.set(port.port_id, row);
    }
    return [...byPort.values()].sort((a, b) => b.value - a.value).slice(0, 6);
  }, [stats.destinations]);

  const hasPredictions = stats.withPrediction > 0;

  return (
    <>
      <Figures
        items={[
          { label: "Due within 6 h", value: fmt(stats.arriving6h) },
          { label: "Due within 24 h", value: fmt(stats.arriving24h) },
          {
            label: "MARLEY predictions",
            value: fmt(stats.withPrediction),
            note: hasPredictions ? `${pct(stats.withPrediction, stats.total)} of the fleet` : "model not trained yet",
          },
          hasPredictions
            ? {
                label: "Crew vs MARLEY",
                value: stats.medianAbsGapMin != null ? formatDuration(stats.medianAbsGapMin) : "–",
                note: "typical ETA difference",
              }
            : {
                label: "Reporting a destination",
                value: fmt(stats.withDestination),
                note: `${pct(stats.withDestination, stats.total)} of the fleet`,
              },
        ]}
      />
      {!hasPredictions && (
        <p className="hint">Until a model is trained, arrivals use the ETA the crew entered in AIS.</p>
      )}

      <Section title="Arrivals per hour" aside="next 24 h">
        <Columns
          data={stats.arrivalsByHour.map((h) => {
            const from = new Date(h.at - 3_600_000);
            const hh = from.toLocaleTimeString("en-GB", { hour: "2-digit", minute: "2-digit" });
            return {
              label: from.toLocaleTimeString("en-GB", { hour: "2-digit" }),
              value: h.count,
              hint: `from ${hh}`,
              parts: hasPredictions
                ? [
                    { value: h.marley, color: ACCENT, label: "MARLEY" },
                    { value: h.ais, color: "#3a5a85", label: "Crew ETA" },
                  ]
                : undefined,
            };
          })}
          labelEvery={4}
          color={ACCENT}
          unit=" arrivals"
        />
      </Section>

      <Section title="Port" aside={<PortSelect ports={ports} value={portId} onChange={onPort} />}>
        <dl className="pair">
          <div>
            <dt>Expected, next 48 h</dt>
            <dd>{arrivals ? arrivals.expected.length : arrivalsFailed ? "–" : "…"}</dd>
          </div>
          <div>
            <dt>Arrived, last 24 h</dt>
            <dd>{arrivals ? arrivals.recent.length : arrivalsFailed ? "–" : "…"}</dd>
          </div>
        </dl>
        {topPorts.length > 0 && (
          <>
            <h3 className="subhead">Most frequent destinations this week</h3>
            <BarList
              data={topPorts}
              color={ACCENT}
              active={activePort?.name}
              onSelect={(d) => {
                const id = topPorts.find((p) => p.label === d.label)?.id;
                if (id) onPort(id);
              }}
            />
          </>
        )}
      </Section>

      <Section title="Next arrivals">
        {stats.upcoming.length ? (
          <ol className="rows">
            {stats.upcoming.slice(0, 12).map((v) => {
              const port = resolvePort(v.destination_port_id, v.destination);
              return (
                <li key={v.mmsi}>
                  <button className="row" onClick={() => onSelectVessel(v.mmsi)}>
                    <span className="dot" style={{ background: CATEGORY_COLORS[vesselCategory(v.ship_type)] }} />
                    <span className="row-main">
                      {v.name ?? `MMSI ${v.mmsi}`}
                      <span className="row-sub">
                        to {port?.name ?? v.destination ?? "unknown"}
                        {v.source === "ais" ? ", crew ETA" : ""}
                      </span>
                    </span>
                    <span className="row-value" title={formatTime(v.eta)}>
                      {relative(v.eta)}
                    </span>
                  </button>
                </li>
              );
            })}
          </ol>
        ) : (
          <p className="empty">No arrivals expected yet.</p>
        )}
      </Section>
    </>
  );
}

// ------------------------------------------------------------------ Weather

function WeatherTab({
  stations,
  ports,
  activePort,
  onPort,
}: {
  stations: StationWeather[];
  ports: Port[];
  activePort: Port | undefined;
  onPort: (id: string) => void;
}) {
  const here = activePort ? conditionsNear(stations, activePort, 60) : null;
  const all = useMemo(() => stations.map((s) => ({ s, c: conditions(s) })), [stations]);
  const winds = all.filter((x) => x.c.windSpeed != null);
  const temps = all.filter((x) => x.c.temperature != null).map((x) => x.c.temperature!);
  const avgWind = winds.length ? winds.reduce((s, x) => s + x.c.windSpeed!, 0) / winds.length : null;
  const gust = all.reduce<{ v: number; s: StationWeather } | null>(
    (best, x) => (x.c.gust != null && (!best || x.c.gust > best.v) ? { v: x.c.gust, s: x.s } : best),
    null,
  );
  const portRows = useMemo(
    () =>
      ports
        .map((p) => ({ p, c: conditionsNear(stations, p, 40).conditions }))
        .filter((x): x is { p: Port; c: Conditions } => x.c?.windSpeed != null),
    [ports, stations],
  );

  if (!stations.length) return <p className="empty">Waiting for weather observations…</p>;

  return (
    <>
      <Section title="Conditions at" aside={<PortSelect ports={ports} value={activePort?.port_id} onChange={onPort} />}>
        {here?.conditions ? <PortConditions c={here.conditions} stationCount={here.count} /> : (
          <p className="empty">No weather station within 60 km of this port.</p>
        )}
      </Section>

      <Section title="Across the coast" aside={`${stations.length} stations`}>
        <dl className="pair four">
          <div>
            <dt>Average wind</dt>
            <dd>{avgWind != null ? `${avgWind.toFixed(1)} m/s` : "–"}</dd>
          </div>
          <div>
            <dt>Strongest gust</dt>
            <dd>{gust ? `${gust.v.toFixed(1)} m/s` : "–"}</dd>
            {gust && <dd className="note">{gustPlace(ports, gust.s)}</dd>}
          </div>
          <div>
            <dt>Coldest</dt>
            <dd>{temps.length ? `${Math.min(...temps).toFixed(0)} °C` : "–"}</dd>
          </div>
          <div>
            <dt>Warmest</dt>
            <dd>{temps.length ? `${Math.max(...temps).toFixed(0)} °C` : "–"}</dd>
          </div>
        </dl>
      </Section>

      <Section title="Ports">
        <table className="table">
          <thead>
            <tr>
              <th scope="col">Port</th>
              <th scope="col" className="num">Temp.</th>
              <th scope="col" className="num">Wind</th>
              <th scope="col" className="num">Gusts</th>
            </tr>
          </thead>
          <tbody>
            {portRows.map(({ p, c }) => (
              <tr key={p.port_id} onClick={() => onPort(p.port_id)} aria-selected={p.port_id === activePort?.port_id}>
                <td>{p.name}</td>
                <td className="num">{c.temperature != null ? `${c.temperature.toFixed(0)}°` : "–"}</td>
                <td className="num">
                  <span className="wind">
                    <span
                      className="wind-dot"
                      style={{ background: WIND_CLASS_COLORS[windClass(c.windSpeed!)] }}
                      aria-hidden
                    />
                    {c.windSpeed!.toFixed(0)} m/s {c.windFrom != null ? compassPoint(c.windFrom) : ""}
                  </span>
                </td>
                <td className="num">{c.gust != null ? c.gust.toFixed(0) : "–"}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </Section>
    </>
  );
}

function PortConditions({ c, stationCount }: { c: Conditions; stationCount: number }) {
  const cls = c.windSpeed != null ? windClass(c.windSpeed) : null;
  const bf = c.windSpeed != null ? beaufort(c.windSpeed) : null;
  const facts: [string, string][] = [];
  if (c.gust != null) facts.push(["Gusts", `${c.gust.toFixed(1)} m/s`]);
  if (c.precipitation != null) facts.push(["Rain, last hour", `${c.precipitation.toFixed(1)} mm`]);
  if (c.waveHeight != null) facts.push(["Waves", `${c.waveHeight.toFixed(1)} m`]);
  if (c.visibility != null) facts.push(["Visibility", `${(c.visibility / 1000).toFixed(1)} km`]);
  if (c.humidity != null) facts.push(["Humidity", `${Math.round(c.humidity)}%`]);
  if (c.pressure != null) facts.push(["Pressure", `${Math.round(c.pressure)} hPa`]);

  return (
    <div className="conditions">
      <div className="conditions-main">
        <WindCompass from={c.windFrom} speed={c.windSpeed} gust={null} color={cls ? WIND_CLASS_COLORS[cls] : ACCENT} />
        <div>
          <p className="temp">{c.temperature != null ? `${c.temperature.toFixed(1)}°` : "–"}</p>
          {bf && (
            <p className="wind-line">
              <span className="wind-dot" style={{ background: WIND_CLASS_COLORS[cls!] }} aria-hidden />
              {bf.name}
              {c.windFrom != null && ` from the ${compassPoint(c.windFrom)}`}
            </p>
          )}
        </div>
      </div>
      {facts.length > 0 && (
        <dl className="facts">
          {facts.map(([k, v]) => (
            <div key={k}>
              <dt>{k}</dt>
              <dd>{v}</dd>
            </div>
          ))}
        </dl>
      )}
      <p className="source">
        {stationCount === 1 ? "Nearest station" : `${stationCount} nearby stations`}, observed {relative(c.observedAt)}
      </p>
    </div>
  );
}
