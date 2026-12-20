import { type FormEvent, useEffect, useState } from "react";
import { api, type StationWeather } from "./api";
import { ChatWidget } from "./ChatView";
import { CATEGORY_COLORS, isUnderWay, type VesselCategory } from "./format";
import { LiveVessels, useLive } from "./live";
import { MapGuard, supportsWebGL2 } from "./MapGuard";
import { DENSITY_GRADIENT, MapView } from "./MapView";
import { type FlyTarget, Sidebar } from "./Sidebar";
import { TEMPERATURE_GRADIENT } from "./weatherOverlay";
import { VesselPanel } from "./VesselPanel";

// One feed for the page; in development, hot reloads keep the same instance (and its socket).
const live: LiveVessels = import.meta.hot?.data.live ?? new LiveVessels();
if (import.meta.hot) import.meta.hot.data.live = live;

export function App() {
  const store = useLive(live);
  const [chatOpen, setChatOpen] = useState(false);
  const [selected, setSelected] = useState<number | null>(null);
  const [focus, setFocus] = useState<{ mmsi: number; at: number } | null>(null);
  const [underWayOnly, setUnderWayOnly] = useState(false);
  const [density, setDensity] = useState(false);
  const [draft, setDraft] = useState("");
  const [showWind, setShowWind] = useState(true);
  const [showTemp, setShowTemp] = useState(true);
  const [stations, setStations] = useState<StationWeather[]>([]);
  const [fly, setFly] = useState<FlyTarget | null>(null);
  const [mapSupported] = useState(() => supportsWebGL2());
  const [collapsed, setCollapsed] = useState(() => window.matchMedia("(max-width: 720px)").matches);

  useEffect(() => live.start(), []);

  // Latest Frost observations: shared by the sidebar and the map's weather layer.
  useEffect(() => {
    const abort = new AbortController();
    const load = () =>
      api
        .weatherStations(abort.signal)
        .then(setStations)
        .catch(() => undefined);
    load();
    const timer = window.setInterval(load, 10 * 60_000);
    return () => {
      abort.abort();
      window.clearInterval(timer);
    };
  }, []);

  function ask(question: string) {
    setDraft(question);
    setChatOpen(true);
  }

  let underWay = 0;
  for (const v of store.vessels.values()) if (isUnderWay(v.sog, v.nav_status)) underWay++;

  return (
    <div className="app">
      <header className="topbar">
        <h1 className="brand">
          <svg className="brand-mark" viewBox="0 0 24 24" width="22" height="22" aria-hidden>
            <rect width="24" height="24" rx="6" fill="currentColor" />
            <path d="M12 4.5 15 12h-6Z" fill="#fff" />
            <path d="M12 19.5 9 12h6Z" fill="#fff" opacity="0.45" />
          </svg>
          Marley
          <span className="brand-sub">Norwegian coastal traffic</span>
        </h1>
        <Search
          onFound={(mmsi) => {
            setSelected(mmsi);
            setFocus({ mmsi, at: Date.now() });
          }}
        />
        <LiveBadge store={store} underWay={underWay} />
      </header>

      <main className="map-view">
        <Sidebar
          live={live}
          stations={stations}
          collapsed={collapsed}
          onToggle={() => setCollapsed((c) => !c)}
          onSelectVessel={(mmsi) => {
            setSelected(mmsi);
            setFocus({ mmsi, at: Date.now() });
          }}
          onFly={setFly}
        />
        <div className="map-area">
          <MapGuard supported={mapSupported}>
            <MapView
              live={live}
              selected={selected}
              onSelect={setSelected}
              underWayOnly={underWayOnly}
              density={density}
              focus={focus}
              stations={stations}
              windFlow={showWind}
              temperature={showTemp}
              fly={fly}
            />
          </MapGuard>
        {mapSupported && (
          <Legend
            underWayOnly={underWayOnly}
            onToggle={setUnderWayOnly}
            density={density}
            onDensityToggle={(on) => {
              setDensity(on);
              if (on) setShowTemp(false); // one coloured field at a time
            }}
            wind={showWind}
            onWindToggle={setShowWind}
            temperature={showTemp}
            onTemperatureToggle={(on) => {
              setShowTemp(on);
              if (on) setDensity(false);
            }}
            stationCount={stations.length}
          />
        )}
        {selected != null && (
          <VesselPanel
            mmsi={selected}
            vessel={store.vessels.get(selected)}
            onClose={() => setSelected(null)}
            onAsk={ask}
          />
        )}
        </div>
      </main>
      <ChatWidget open={chatOpen} onOpenChange={setChatOpen} draft={draft} onDraftChange={setDraft} />
    </div>
  );
}

function LiveBadge({ store, underWay }: { store: LiveVessels; underWay: number }) {
  const [, tick] = useState(0);
  useEffect(() => {
    const timer = window.setInterval(() => tick((n) => n + 1), 1000);
    return () => window.clearInterval(timer);
  }, []);
  const now = Date.now();
  const age = store.lastMessageAt ? Math.round((now - store.lastMessageAt) / 1000) : null;
  const retryIn = store.nextRetryAt ? Math.max(0, Math.ceil((store.nextRetryAt - now) / 1000)) : null;
  return (
    <div className={`status ${store.status}`} title={age != null ? `Last update ${age} s ago` : undefined} role="status">
      <span className="status-dot" aria-hidden />
      {store.status === "live" && (
        <span>
          Live, <strong>{store.vessels.size.toLocaleString("en")}</strong> vessels ({underWay.toLocaleString("en")} under
          way)
        </span>
      )}
      {store.status === "connecting" && <span>Connecting to the live feed…</span>}
      {store.status === "reconnecting" && (
        <>
          <span>Connection lost{retryIn ? `, retrying in ${retryIn} s` : ", retrying"}</span>
          <button className="text-btn" onClick={() => store.retryNow()}>
            Retry now
          </button>
        </>
      )}
    </div>
  );
}

function Search({ onFound }: { onFound: (mmsi: number) => void }) {
  const [query, setQuery] = useState("");
  const [missing, setMissing] = useState(false);

  function submit(e: FormEvent) {
    e.preventDefault();
    const q = query.trim().toUpperCase();
    if (!q) return;
    let match: number | undefined;
    for (const v of live.vessels.values()) {
      if (String(v.mmsi) === q || v.name?.toUpperCase() === q) {
        match = v.mmsi;
        break;
      }
      if (match === undefined && v.name?.toUpperCase().includes(q)) match = v.mmsi;
    }
    setMissing(match === undefined);
    if (match !== undefined) onFound(match);
  }

  return (
    <form className={`search ${missing ? "missing" : ""}`} onSubmit={submit} role="search">
      <svg viewBox="0 0 16 16" width="15" height="15" aria-hidden>
        <circle cx="7" cy="7" r="4.8" fill="none" stroke="currentColor" strokeWidth="1.5" />
        <path d="m10.5 10.5 3.5 3.5" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" />
      </svg>
      <input
        value={query}
        onChange={(e) => {
          setQuery(e.target.value);
          setMissing(false);
        }}
        placeholder="Find a vessel by name or MMSI"
        aria-label="Find vessel"
      />
      {missing && <span className="search-miss">No live vessel matches</span>}
    </form>
  );
}

interface LegendProps {
  underWayOnly: boolean;
  onToggle: (value: boolean) => void;
  density: boolean;
  onDensityToggle: (value: boolean) => void;
  wind: boolean;
  onWindToggle: (value: boolean) => void;
  temperature: boolean;
  onTemperatureToggle: (value: boolean) => void;
  stationCount: number;
}

function Legend(props: LegendProps) {
  const { underWayOnly, onToggle, density, onDensityToggle, wind, onWindToggle, temperature, onTemperatureToggle } = props;
  const [open, setOpen] = useState(true);
  return (
    <div className="panel layers">
      <button className="layers-head" onClick={() => setOpen(!open)} aria-expanded={open}>
        Map layers
        <svg viewBox="0 0 16 16" width="14" height="14" aria-hidden style={{ transform: open ? "rotate(180deg)" : undefined }}>
          <path d="M4 6l4 4 4-4" fill="none" stroke="currentColor" strokeWidth="1.6" strokeLinecap="round" strokeLinejoin="round" />
        </svg>
      </button>
      {open && (
        <div className="layers-body">
          <Toggle checked={wind} onChange={onWindToggle} label="Wind" />
          <Toggle checked={temperature} onChange={onTemperatureToggle} label="Temperature" />
          {temperature && (
            <div className="scale" aria-label="Temperature scale">
              <div className="scale-bar" style={{ background: TEMPERATURE_GRADIENT }} />
              <div className="scale-ticks">
                <span>−15°</span>
                <span>0°</span>
                <span>+15°</span>
              </div>
            </div>
          )}
          <Toggle checked={density} onChange={onDensityToggle} label="Traffic density, 24 h" />
          {density && (
            <div className="scale" aria-label="Traffic density scale">
              <div className="scale-bar" style={{ background: DENSITY_GRADIENT }} />
              <div className="scale-ticks">
                <span>Quiet</span>
                <span>Busy lanes</span>
              </div>
            </div>
          )}
          <Toggle checked={underWayOnly} onChange={onToggle} label="Only vessels under way" />
          <details className="vessel-key">
            <summary>Vessel types</summary>
            <ul>
              {(Object.entries(CATEGORY_COLORS) as [VesselCategory, string][]).map(([category, color]) => (
                <li key={category}>
                  <span className="dot" style={{ background: color }} />
                  {category === "high_speed" ? "High-speed" : category[0].toUpperCase() + category.slice(1)}
                </li>
              ))}
            </ul>
            <p>Arrows are moving, dots are stopped.</p>
          </details>
          {(wind || temperature) && (
            <p className="layers-note">Weather is estimated between {props.stationCount} stations.</p>
          )}
        </div>
      )}
    </div>
  );
}

function Toggle({ checked, onChange, label }: { checked: boolean; onChange: (v: boolean) => void; label: string }) {
  return (
    <label className="toggle">
      <span>{label}</span>
      <input type="checkbox" role="switch" checked={checked} onChange={(e) => onChange(e.target.checked)} />
      <span className="switch" aria-hidden />
    </label>
  );
}
