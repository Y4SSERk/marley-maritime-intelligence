import { type FormEvent, useEffect, useState } from "react";
import { ChatView } from "./ChatView";
import { CATEGORY_COLORS, isUnderWay, type VesselCategory } from "./format";
import { LiveVessels, useLive } from "./live";
import { MapView } from "./MapView";
import { VesselPanel } from "./VesselPanel";

type View = "map" | "chat";

const live = new LiveVessels();

export function App() {
  const store = useLive(live);
  const [view, setView] = useState<View>("map");
  const [selected, setSelected] = useState<number | null>(null);
  const [focus, setFocus] = useState<{ mmsi: number; at: number } | null>(null);
  const [underWayOnly, setUnderWayOnly] = useState(false);
  const [draft, setDraft] = useState("");

  useEffect(() => live.start(), []);

  function ask(question: string) {
    setDraft(question);
    setView("chat");
  }

  let underWay = 0;
  for (const v of store.vessels.values()) if (isUnderWay(v.sog, v.nav_status)) underWay++;

  return (
    <div className="app">
      <header className="topbar">
        <h1>
          MARLEY <span>live ETA · Norwegian waters</span>
        </h1>
        <nav role="tablist">
          <button role="tab" aria-selected={view === "map"} onClick={() => setView("map")}>
            Map
          </button>
          <button role="tab" aria-selected={view === "chat"} onClick={() => setView("chat")}>
            Agent
          </button>
        </nav>
        {view === "map" && (
          <Search
            onFound={(mmsi) => {
              setSelected(mmsi);
              setFocus({ mmsi, at: Date.now() });
            }}
          />
        )}
        <LiveBadge store={store} underWay={underWay} />
      </header>

      {/* The map stays mounted behind the chat so the live feed and the map state survive a tab switch. */}
      <main className="map-view" hidden={view !== "map"}>
        <MapView live={live} selected={selected} onSelect={setSelected} underWayOnly={underWayOnly} focus={focus} />
        <Legend underWayOnly={underWayOnly} onToggle={setUnderWayOnly} />
        {selected != null && (
          <VesselPanel
            mmsi={selected}
            vessel={store.vessels.get(selected)}
            onClose={() => setSelected(null)}
            onAsk={ask}
          />
        )}
      </main>
      {view === "chat" && (
        <main className="chat-view">
          <ChatView draft={draft} onDraftChange={setDraft} />
        </main>
      )}
    </div>
  );
}

function LiveBadge({ store, underWay }: { store: LiveVessels; underWay: number }) {
  const [, tick] = useState(0);
  useEffect(() => {
    const timer = window.setInterval(() => tick((n) => n + 1), 1000);
    return () => window.clearInterval(timer);
  }, []);
  const age = store.lastMessageAt ? Math.round((Date.now() - store.lastMessageAt) / 1000) : null;
  const label = store.status === "live" ? "Live" : store.status === "connecting" ? "Connecting" : "Reconnecting";
  return (
    <div className={`live-badge ${store.status}`} title={age != null ? `Last message ${age} s ago` : undefined}>
      <span className="dot" />
      {label}
      {store.status === "live" && (
        <span className="muted">
          {store.vessels.size.toLocaleString("en")} vessels · {underWay.toLocaleString("en")} under way
        </span>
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
      <input
        value={query}
        onChange={(e) => {
          setQuery(e.target.value);
          setMissing(false);
        }}
        placeholder="Find vessel (name or MMSI)"
        aria-label="Find vessel"
      />
    </form>
  );
}

function Legend({ underWayOnly, onToggle }: { underWayOnly: boolean; onToggle: (value: boolean) => void }) {
  return (
    <div className="panel legend">
      {(Object.entries(CATEGORY_COLORS) as [VesselCategory, string][]).map(([category, color]) => (
        <span key={category}>
          <span className="swatch" style={{ background: color }} />
          {category.replace("_", "-")}
        </span>
      ))}
      <label>
        <input type="checkbox" checked={underWayOnly} onChange={(e) => onToggle(e.target.checked)} /> Under way only
      </label>
      <span className="muted small">Arrows: moving · dots: stopped</span>
    </div>
  );
}
