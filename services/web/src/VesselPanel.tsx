import { useEffect, useState } from "react";
import { api, ApiError, type VesselDetail, type VesselSummary } from "./api";
import { resolvePort } from "./ports";
import { PREDICTION_MAX_AGE_MS } from "./stats";
import { ago, CATEGORY_COLORS, formatDuration, formatTime, navStatusLabel, relative, vesselCategory } from "./format";

interface Props {
  vessel: VesselSummary | undefined;
  mmsi: number;
  onClose: () => void;
  onAsk: (question: string) => void;
}

/** Selected vessel: live state from the WebSocket, static data and ETA factors from /vessels/{mmsi}. */
export function VesselPanel({ vessel, mmsi, onClose, onAsk }: Props) {
  const [detail, setDetail] = useState<VesselDetail | null>(null);
  const [error, setError] = useState<string | null>(null);
  const predictedAt = vessel?.predicted_at;

  // Reload only when the vessel or its prediction changes, not on every position.
  useEffect(() => {
    const abort = new AbortController();
    setError(null);
    api
      .vessel(mmsi, abort.signal)
      .then(setDetail)
      .catch((e: unknown) => {
        if (e instanceof ApiError) setError(e.message);
      });
    return () => abort.abort();
  }, [mmsi, predictedAt]);

  const info = detail?.mmsi === mmsi ? detail : null;
  const name = vessel?.name ?? info?.static?.name ?? `MMSI ${mmsi}`;
  const category = vesselCategory(vessel?.ship_type ?? info?.static?.ship_type ?? null);
  const prediction = info?.prediction;
  const aisEta = vessel?.ais_eta ?? info?.static?.ais_eta ?? null;
  const lastPredicted = vessel?.eta_predicted ?? prediction?.eta_predicted ?? null;
  const lastPredictedAt = vessel?.predicted_at ?? prediction?.predicted_at ?? null;
  // Predictions stop once the vessel is in port: an old one is from a finished voyage, not a current ETA.
  const current = lastPredictedAt != null && Date.now() - new Date(lastPredictedAt).getTime() < PREDICTION_MAX_AGE_MS;
  const predicted = current ? lastPredicted : null;
  const port = resolvePort(vessel?.destination_port_id ?? prediction?.destination_port_id ?? null, vessel?.destination ?? info?.static?.destination ?? null);
  const gap = aisEta && predicted ? (new Date(aisEta).getTime() - new Date(predicted).getTime()) / 60_000 : null;

  return (
    <aside className="panel vessel-panel" aria-label="Selected vessel">
      <header>
        <div>
          <h2>{name}</h2>
          <p className="muted">
            <span className="swatch" style={{ background: CATEGORY_COLORS[category] }} /> {category.replace("_", "-")} · MMSI {mmsi}
            {info?.static?.imo ? ` · IMO ${info.static.imo}` : ""}
          </p>
        </div>
        <button className="icon" onClick={onClose} aria-label="Close">
          ×
        </button>
      </header>

      {!vessel && <p className="notice">No live position in the last 30 minutes.</p>}
      {error && !vessel && <p className="notice">{error}</p>}

      <section className="eta">
        <div>
          <span className="label">MARLEY ETA</span>
          <strong>{predicted ? formatTime(predicted) : "–"}</strong>
          <span className="muted">
            {predicted
              ? relative(predicted)
              : lastPredicted
                ? "no current prediction"
                : vessel?.destination
                  ? "no prediction yet"
                  : "no destination"}
          </span>
        </div>
        <div>
          <span className="label">AIS ETA (crew)</span>
          <strong>{formatTime(aisEta)}</strong>
          <span className="muted">{gap != null ? `${formatDuration(Math.abs(gap))} ${gap > 0 ? "later" : "earlier"}` : ""}</span>
        </div>
      </section>

      <dl>
        <dt>Destination</dt>
        <dd>
          {port ? `${port.name} (${port.port_id})` : (vessel?.destination ?? info?.static?.destination ?? "–")}
          {port && vessel?.destination && vessel.destination.trim().toUpperCase() !== port.port_id && (
            <span className="muted"> · AIS “{vessel.destination}”</span>
          )}
        </dd>
        {vessel && (
          <>
            <dt>Speed / course</dt>
            <dd>
              {vessel.sog?.toFixed(1) ?? "–"} kn · {vessel.cog?.toFixed(0) ?? "–"}°
            </dd>
            <dt>Status</dt>
            <dd>{navStatusLabel(vessel.nav_status) ?? "–"}</dd>
            <dt>Last position</dt>
            <dd>{ago(vessel.ts)}</dd>
          </>
        )}
        {info?.static && (
          <>
            <dt>Size</dt>
            <dd>
              {info.static.length ?? "–"} × {info.static.beam ?? "–"} m, draught {info.static.draught ?? "–"} m
            </dd>
          </>
        )}
      </dl>

      {prediction?.factors && <Factors factors={prediction.factors} />}
      {prediction?.model_name && (
        <p className="muted small">
          Model {prediction.model_name} v{prediction.model_version} · predicted {ago(prediction.predicted_at)}
        </p>
      )}

      <button className="primary" onClick={() => onAsk(`What is the status and ETA of vessel ${name} (MMSI ${mmsi})?`)}>
        Ask the agent about this vessel
      </button>
    </aside>
  );
}

/** Main drivers of the prediction (FR-11): numeric factors as bars, largest first. */
function Factors({ factors }: { factors: Record<string, unknown> }) {
  const entries = Object.entries(factors);
  const numeric = entries.filter((e): e is [string, number] => typeof e[1] === "number");
  const max = Math.max(...numeric.map(([, v]) => Math.abs(v)), 1e-9);
  const sorted = numeric.sort((a, b) => Math.abs(b[1]) - Math.abs(a[1])).slice(0, 6);
  const other = entries.filter(([, v]) => typeof v !== "number");
  return (
    <section className="factors">
      <h3>Main factors</h3>
      {sorted.map(([key, value]) => (
        <div className="factor" key={key}>
          <span>{key.replaceAll("_", " ")}</span>
          <span className="bar" style={{ width: `${(Math.abs(value) / max) * 100}%` }} />
          <span className="value">{Number(value.toFixed(2))}</span>
        </div>
      ))}
      {other.map(([key, value]) => (
        <div className="factor" key={key}>
          <span>{key.replaceAll("_", " ")}</span>
          <span className="value text">{String(value)}</span>
        </div>
      ))}
    </section>
  );
}
