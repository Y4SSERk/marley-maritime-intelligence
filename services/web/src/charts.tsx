// Small dependency-free SVG charts for the dashboard sidebar. Each mark has a hover tooltip.

import { type ReactNode, useState } from "react";

interface Tip {
  x: number;
  y: number;
  text: ReactNode;
}

function Tooltip({ tip }: { tip: Tip | null }) {
  if (!tip) return null;
  return (
    <div className="chart-tip" style={{ left: tip.x, top: tip.y }}>
      {tip.text}
    </div>
  );
}

export interface Datum {
  label: string;
  value: number;
  color?: string;
  hint?: string;
  /** Stacked segments (bottom first); value must be their sum. */
  parts?: { value: number; color: string; label: string }[];
}

/** Vertical columns with rounded tops, sparse x labels, one recessive baseline. */
export function Columns({
  data,
  height = 110,
  color = "var(--series-1)",
  labelEvery = 1,
  unit = "",
  onSelect,
}: {
  data: Datum[];
  height?: number;
  color?: string;
  labelEvery?: number;
  unit?: string;
  onSelect?: (d: Datum) => void;
}) {
  const [tip, setTip] = useState<Tip | null>(null);
  const [hoverIdx, setHoverIdx] = useState<number | null>(null);
  const width = 320;
  const pad = { top: 14, bottom: 18 };
  const max = Math.max(1, ...data.map((d) => d.value));
  const step = width / data.length;
  const bar = Math.max(2, step - 3);
  const plot = height - pad.top - pad.bottom;
  const peak = data.reduce((best, d, i) => (d.value > data[best].value ? i : best), 0);
  return (
    <div
      className="chart"
      onMouseLeave={() => {
        setTip(null);
        setHoverIdx(null);
      }}
    >
      <svg viewBox={`0 0 ${width} ${height}`} role="img" aria-label="Column chart">
        <line x1={0} x2={width} y1={height - pad.bottom} y2={height - pad.bottom} className="axis" />
        {data.map((d, i) => {
          const h = (d.value / max) * plot;
          const x = i * step + (step - bar) / 2;
          const y = height - pad.bottom - h;
          return (
            <g key={d.label + i}>
              {h > 0 && !d.parts && (
                <path
                  d={roundedTop(x, y, bar, h, Math.min(4, bar / 2))}
                  fill={d.color ?? color}
                  opacity={hoverIdx == null || hoverIdx === i ? 1 : 0.45}
                />
              )}
              {h > 0 &&
                d.parts &&
                (() => {
                  let base = height - pad.bottom;
                  const shown = d.parts.filter((p) => p.value > 0);
                  return shown.map((p, k) => {
                    const ph = (p.value / max) * plot;
                    const top = base - ph;
                    const last = k === shown.length - 1;
                    const seg = (
                      <path
                        key={p.label}
                        d={last ? roundedTop(x, top, bar, ph, Math.min(4, bar / 2)) : `M${x},${base}V${top + 1}H${x + bar}V${base}Z`}
                        fill={p.color}
                        opacity={hoverIdx == null || hoverIdx === i ? 1 : 0.45}
                      />
                    );
                    base = top - 1; // 1px surface gap between segments
                    return seg;
                  });
                })()}
              <rect
                x={i * step}
                y={pad.top}
                width={step}
                height={plot}
                fill="transparent"
                style={{ cursor: onSelect ? "pointer" : undefined }}
                onClick={() => onSelect?.(d)}
                onMouseEnter={(e) => {
                  setHoverIdx(i);
                  setTip({
                    x: hostX(e, (i + 0.5) / data.length),
                    y: 0,
                    text: (
                      <>
                        <strong>
                          {d.value.toLocaleString("en")}
                          {unit}
                        </strong>{" "}
                        {d.hint ?? d.label}
                        {d.parts?.map((p) => (
                          <span key={p.label} className="tip-part">
                            <span className="swatch" style={{ background: p.color }} />
                            {p.label} {p.value}
                          </span>
                        ))}
                      </>
                    ),
                  });
                }}
              />
              {i % labelEvery === 0 && (
                <text x={i * step + step / 2} y={height - 4} className="tick" textAnchor="middle">
                  {d.label}
                </text>
              )}
            </g>
          );
        })}
        {data[peak].value > 0 && (
          <text
            x={peak * step + step / 2}
            y={height - pad.bottom - (data[peak].value / max) * plot - 4}
            className="value-label"
            textAnchor="middle"
          >
            {data[peak].value}
          </text>
        )}
      </svg>
      <Tooltip tip={tip} />
    </div>
  );
}

/** x position (px) inside the chart box for a fraction of its width. */
function hostX(e: React.MouseEvent, fraction: number): number {
  const box = (e.currentTarget as SVGElement).ownerSVGElement!.getBoundingClientRect();
  return box.width * fraction;
}

function roundedTop(x: number, y: number, w: number, h: number, r: number): string {
  const rr = Math.min(r, h);
  return `M${x},${y + h}V${y + rr}Q${x},${y} ${x + rr},${y}H${x + w - rr}Q${x + w},${y} ${x + w},${y + rr}V${y + h}Z`;
}

/** Horizontal bar list: label left, value right, thin bar beneath. Clickable rows. */
export function BarList({
  data,
  color = "var(--series-1)",
  onSelect,
  active,
  format = (v) => v.toLocaleString("en"),
}: {
  data: Datum[];
  color?: string;
  onSelect?: (d: Datum) => void;
  active?: string | null;
  format?: (v: number) => string;
}) {
  const max = Math.max(1, ...data.map((d) => d.value));
  const total = data.reduce((s, d) => s + d.value, 0) || 1;
  return (
    <ul className="bar-list">
      {data.map((d) => (
        <li
          key={d.label}
          className={`${onSelect ? "clickable" : ""} ${active === d.label ? "active" : ""}`}
          onClick={() => onSelect?.(d)}
          title={`${d.hint ?? d.label}: ${format(d.value)} (${Math.round((d.value / total) * 100)} %)`}
        >
          <div className="row">
            <span className="name">
              {d.color && <span className="swatch" style={{ background: d.color }} />}
              {d.label}
            </span>
            <span className="num">{format(d.value)}</span>
          </div>
          <div className="track">
            <div className="fill" style={{ width: `${(d.value / max) * 100}%`, background: d.color ?? color }} />
          </div>
        </li>
      ))}
    </ul>
  );
}

/** Line + soft area, with a crosshair tooltip. */
export function Sparkline({
  points,
  height = 56,
  color = "var(--series-1)",
  format = (v: number) => v.toLocaleString("en"),
}: {
  points: { t: number; v: number }[];
  height?: number;
  color?: string;
  format?: (v: number) => string;
}) {
  const [hover, setHover] = useState<number | null>(null);
  const width = 320;
  if (points.length < 2) return null;
  const vs = points.map((p) => p.v);
  const lo = Math.min(...vs);
  const hi = Math.max(...vs);
  const span = hi - lo || 1;
  const t0 = points[0].t;
  const t1 = points[points.length - 1].t;
  const x = (t: number) => ((t - t0) / (t1 - t0 || 1)) * (width - 4) + 2;
  const y = (v: number) => height - 6 - ((v - lo) / span) * (height - 14);
  const d = points.map((p, i) => `${i ? "L" : "M"}${x(p.t).toFixed(1)},${y(p.v).toFixed(1)}`).join("");
  const id = `spark-${color.replace(/[^a-z0-9]/gi, "")}`;
  // The points can shrink under a hovered index: fall back to the latest point.
  const hovered = hover != null ? points[hover] : undefined;
  const h = hovered ?? points[points.length - 1];
  return (
    <div className="chart">
      <svg
        viewBox={`0 0 ${width} ${height}`}
        onMouseMove={(e) => {
          const box = e.currentTarget.getBoundingClientRect();
          const t = t0 + ((e.clientX - box.left) / box.width) * (t1 - t0);
          let best = 0;
          points.forEach((p, i) => {
            if (Math.abs(p.t - t) < Math.abs(points[best].t - t)) best = i;
          });
          setHover(best);
        }}
        onMouseLeave={() => setHover(null)}
      >
        <defs>
          <linearGradient id={id} x1="0" x2="0" y1="0" y2="1">
            <stop offset="0%" stopColor={color} stopOpacity={0.14} />
            <stop offset="100%" stopColor={color} stopOpacity={0} />
          </linearGradient>
        </defs>
        <path d={`${d}L${x(t1)},${height}L${x(t0)},${height}Z`} fill={`url(#${id})`} />
        <path d={d} fill="none" stroke={color} strokeWidth={2} strokeLinejoin="round" />
        {hovered && <line x1={x(h.t)} x2={x(h.t)} y1={0} y2={height} className="crosshair" />}
        <circle cx={x(h.t)} cy={y(h.v)} r={4} fill={color} stroke="var(--surface-1)" strokeWidth={2} />
      </svg>
      <div className="spark-caption">
        <strong>{format(h.v)}</strong>
        <span>at {new Date(h.t).toLocaleTimeString("en-GB", { hour: "2-digit", minute: "2-digit" })}</span>
      </div>
    </div>
  );
}

/** Compass rose with the wind arrow pointing where the wind blows TO. */
export function WindCompass({
  from,
  speed,
  gust,
  color,
}: {
  from: number | null;
  speed: number | null;
  gust: number | null;
  color: string;
}) {
  const to = from != null ? (from + 180) % 360 : null;
  return (
    <svg viewBox="0 0 140 140" className="compass" role="img" aria-label="Wind direction">
      <circle cx={70} cy={70} r={62} className="compass-ring" />
      <circle cx={70} cy={70} r={44} className="compass-inner" />
      {Array.from({ length: 36 }, (_, i) => {
        const a = (i * 10 * Math.PI) / 180;
        const long = i % 9 === 0;
        const r1 = long ? 54 : 58;
        return (
          <line
            key={i}
            x1={70 + Math.sin(a) * r1}
            y1={70 - Math.cos(a) * r1}
            x2={70 + Math.sin(a) * 62}
            y2={70 - Math.cos(a) * 62}
            className={long ? "tick-major" : "tick-minor"}
          />
        );
      })}
      {(["N", "E", "S", "W"] as const).map((p, i) => {
        const a = (i * 90 * Math.PI) / 180;
        return (
          <text key={p} x={70 + Math.sin(a) * 47} y={70 - Math.cos(a) * 47 + 4} textAnchor="middle" className="cardinal">
            {p}
          </text>
        );
      })}
      {to != null && (
        <g transform={`rotate(${to} 70 70)`} style={{ transition: "transform .6s" }}>
          <line x1={70} y1={104} x2={70} y2={40} stroke={color} strokeWidth={4} strokeLinecap="round" />
          <path d="M70,26 L80,44 L70,39 L60,44 Z" fill={color} />
          <circle cx={70} cy={104} r={4} fill={color} />
        </g>
      )}
      <circle cx={70} cy={70} r={19} className="compass-hub" />
      <text x={70} y={72} textAnchor="middle" className="compass-speed">
        {speed != null ? speed.toFixed(1) : "–"}
      </text>
      <text x={70} y={83} textAnchor="middle" className="compass-unit">
        m/s
      </text>
      {gust != null && (
        <text x={70} y={136} textAnchor="middle" className="compass-unit">
          gusts {gust.toFixed(1)} m/s
        </text>
      )}
    </svg>
  );
}

/** Part-to-whole as one segmented bar, with a two-column key underneath (count and share). */
export function Composition({ data }: { data: Datum[] }) {
  const [hover, setHover] = useState<string | null>(null);
  const total = data.reduce((sum, d) => sum + d.value, 0) || 1;
  return (
    <div className="composition">
      <div className="composition-bar" role="img" aria-label="Share of each type">
        {data.map((d) => (
          <span
            key={d.label}
            style={{ flexGrow: d.value, background: d.color, opacity: hover && hover !== d.label ? 0.35 : 1 }}
            title={`${d.label}: ${d.value.toLocaleString("en")}`}
            onMouseEnter={() => setHover(d.label)}
            onMouseLeave={() => setHover(null)}
          />
        ))}
      </div>
      <ul className="composition-key">
        {data.map((d) => (
          <li
            key={d.label}
            onMouseEnter={() => setHover(d.label)}
            onMouseLeave={() => setHover(null)}
            className={hover === d.label ? "active" : undefined}
          >
            <span className="dot" style={{ background: d.color }} />
            <span className="name">{d.label}</span>
            <span className="num">{d.value.toLocaleString("en")}</span>
            <span className="share">{Math.round((d.value / total) * 100)}%</span>
          </li>
        ))}
      </ul>
    </div>
  );
}
