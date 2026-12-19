// Weather on the map: a temperature field and animated wind streamlines, both interpolated
// (inverse-distance weighting) from the latest Frost station observations. Two canvases sit over the
// MapLibre canvas. Wind particles live in map (Web Mercator) coordinates and are re-projected every
// frame, so the flow stays attached to the map while it is panned or zoomed.

import type { Map as MapLibreMap } from "maplibre-gl";
import type { StationWeather } from "./api";
import { conditions } from "./weather";

const GRID_PX = 24; // field sampled every 24 screen px, then smoothed
const SPEED_PX = 0.3; // screen px per frame per m/s (6 m/s ≈ 110 px/s), the same at every zoom
const TRAIL = 20; // points kept per streak (~0.33 s of travel)
const PARTICLE_AREA_PX = 850; // one particle per this many px² of map
const MAX_PARTICLES = 2200;
const CONFIDENCE_KM = 320; // the field fades out this far from the nearest station
const TEMP_MIN = -15;
const TEMP_MAX = 15;

interface Sample {
  lat: number;
  lon: number;
  cosLat: number;
  u: number | null; // m/s eastward (direction the wind blows TO)
  v: number | null; // m/s northward
  temp: number | null;
}

/** Diverging cold/warm scale with a neutral grey at 0 °C. */
const TEMP_STOPS: [number, [number, number, number]][] = [
  [-15, [14, 61, 126]],
  [-8, [37, 125, 224]],
  [-3, [132, 185, 243]],
  [0, [128, 137, 151]],
  [3, [244, 165, 130]],
  [8, [236, 70, 71]],
  [15, [150, 20, 40]],
];

export function temperatureColor(t: number): [number, number, number] {
  if (t <= TEMP_STOPS[0][0]) return TEMP_STOPS[0][1];
  for (let i = 1; i < TEMP_STOPS.length; i++) {
    const [t1, c1] = TEMP_STOPS[i];
    if (t <= t1) {
      const [t0, c0] = TEMP_STOPS[i - 1];
      const f = (t - t0) / (t1 - t0);
      return [0, 1, 2].map((k) => Math.round(c0[k] + (c1[k] - c0[k]) * f)) as [number, number, number];
    }
  }
  return TEMP_STOPS[TEMP_STOPS.length - 1][1];
}

export const TEMPERATURE_GRADIENT = `linear-gradient(90deg, ${TEMP_STOPS.map(
  ([t, c]) => `rgb(${c.join(",")}) ${(((t - TEMP_MIN) / (TEMP_MAX - TEMP_MIN)) * 100).toFixed(0)}%`,
).join(", ")})`;

interface Particle {
  xs: number[]; // Mercator x of trail points, oldest first
  ys: number[];
  age: number;
  life: number;
}

const mercX = (lon: number) => (lon + 180) / 360;
const mercY = (lat: number) => {
  const r = (lat * Math.PI) / 180;
  return (1 - Math.log(Math.tan(Math.PI / 4 + r / 2)) / Math.PI) / 2;
};
const lonOf = (mx: number) => mx * 360 - 180;
const latOf = (my: number) => (Math.atan(Math.sinh(Math.PI * (1 - 2 * my))) * 180) / Math.PI;

/** Mercator <-> screen for the current camera (exact without pitch), refreshed every frame. */
interface View {
  m0x: number;
  m0y: number;
  e1x: number;
  e1y: number;
  e2x: number;
  e2y: number;
  inv: [number, number, number, number];
  pxPerMerc: number;
}

export class WeatherOverlay {
  private readonly tempCanvas: HTMLCanvasElement;
  private readonly flowCanvas: HTMLCanvasElement;
  private samples: Sample[] = [];
  private wind = false;
  private temperature = false;
  private cols = 0;
  private rows = 0;
  private gt = new Float32Array(0);
  private gc = new Float32Array(0);
  private particles: Particle[] = [];
  private frame = 0;
  private width = 0;
  private height = 0;
  private dpr = 1;
  private view: View | null = null;
  private readonly reducedMotion = window.matchMedia("(prefers-reduced-motion: reduce)").matches;

  constructor(
    private readonly map: MapLibreMap,
    host: HTMLElement,
  ) {
    this.tempCanvas = this.canvas(host, "weather-temp-canvas");
    this.flowCanvas = this.canvas(host, "weather-flow-canvas");
    map.on("move", this.onMove);
    map.on("resize", this.onResize);
    this.onResize();
  }

  setStations(stations: StationWeather[]): void {
    this.samples = stations.map((s) => {
      const c = conditions(s);
      let u: number | null = null;
      let v: number | null = null;
      if (c.windSpeed != null && c.windFrom != null) {
        const to = ((c.windFrom + 180) * Math.PI) / 180;
        u = Math.sin(to) * c.windSpeed;
        v = Math.cos(to) * c.windSpeed;
      }
      return { lat: s.lat, lon: s.lon, cosLat: Math.cos((s.lat * Math.PI) / 180), u, v, temp: c.temperature };
    });
    this.particles = [];
    this.rebuildTemperature();
  }

  setModes(wind: boolean, temperature: boolean): void {
    this.wind = wind;
    this.temperature = temperature;
    this.tempCanvas.hidden = !temperature;
    this.flowCanvas.hidden = !wind;
    this.rebuildTemperature();
    if (wind && !this.frame) this.frame = requestAnimationFrame(this.tick);
    if (!wind) {
      cancelAnimationFrame(this.frame);
      this.frame = 0;
      this.particles = [];
      this.flowCanvas.getContext("2d")!.clearRect(0, 0, this.flowCanvas.width, this.flowCanvas.height);
    }
  }

  destroy(): void {
    cancelAnimationFrame(this.frame);
    this.map.off("move", this.onMove);
    this.map.off("resize", this.onResize);
    this.tempCanvas.remove();
    this.flowCanvas.remove();
  }

  private canvas(host: HTMLElement, className: string): HTMLCanvasElement {
    const canvas = document.createElement("canvas");
    canvas.className = `weather-canvas ${className}`;
    canvas.hidden = true;
    host.appendChild(canvas);
    return canvas;
  }

  private onResize = (): void => {
    const box = this.map.getContainer();
    this.width = box.clientWidth;
    this.height = box.clientHeight;
    this.dpr = window.devicePixelRatio || 1;
    for (const c of [this.tempCanvas, this.flowCanvas]) {
      c.width = Math.round(this.width * this.dpr);
      c.height = Math.round(this.height * this.dpr);
      c.style.width = `${this.width}px`;
      c.style.height = `${this.height}px`;
    }
    this.rebuildTemperature();
  };

  private onMove = (): void => {
    this.rebuildTemperature();
    // Draw in step with the map so streaks never lag or blink while it moves.
    if (this.wind) this.draw();
  };

  /** Wind (m/s east, north) and confidence at a point, by inverse-distance weighting. */
  private windAt(lat: number, lon: number): [number, number, number] {
    let uSum = 0,
      vSum = 0,
      wSum = 0,
      nearest = Infinity;
    const cosLat = Math.cos((lat * Math.PI) / 180);
    for (const s of this.samples) {
      const dx = (lon - s.lon) * 111.32 * cosLat;
      const dy = (lat - s.lat) * 110.57;
      const d2 = dx * dx + dy * dy;
      if (s.u == null || s.v == null) continue;
      nearest = Math.min(nearest, d2); // confidence comes from stations that measure wind
      const w = 1 / (d2 + 25);
      uSum += s.u * w;
      vSum += s.v * w;
      wSum += w;
    }
    if (!wSum) return [0, 0, 0];
    return [uSum / wSum, vSum / wSum, Math.exp(-nearest / (CONFIDENCE_KM * CONFIDENCE_KM))];
  }

  // ------------------------------------------------------------------ temperature

  private rebuildTemperature(): void {
    if (!this.width || !this.temperature) return;
    // A regional overview: it fades out as you zoom into a harbour, where one station's value would wash
    // over everything.
    const fade = Math.min(1, Math.max(0, (9 - this.map.getZoom()) / 2.5));
    this.tempCanvas.style.opacity = (0.5 * fade).toFixed(3);
    if (fade === 0) return;
    this.cols = Math.ceil(this.width / GRID_PX) + 2;
    this.rows = Math.ceil(this.height / GRID_PX) + 2;
    const n = this.cols * this.rows;
    if (this.gt.length !== n) {
      this.gt = new Float32Array(n);
      this.gc = new Float32Array(n);
    }
    for (let j = 0; j < this.rows; j++) {
      for (let i = 0; i < this.cols; i++) {
        const k = j * this.cols + i;
        const { lat, lng } = this.map.unproject([i * GRID_PX, j * GRID_PX]);
        let tSum = 0,
          tW = 0,
          nearest = Infinity;
        const cosLat = Math.cos((lat * Math.PI) / 180);
        for (const s of this.samples) {
          const dx = (lng - s.lon) * 111.32 * cosLat;
          const dy = (lat - s.lat) * 110.57;
          const d2 = dx * dx + dy * dy;
          if (s.temp == null) continue;
          nearest = Math.min(nearest, d2); // confidence comes from stations that measure temperature
          const w = 1 / (d2 + 25);
          tSum += s.temp * w;
          tW += w;
        }
        this.gt[k] = tW ? tSum / tW : NaN;
        this.gc[k] = Math.exp(-nearest / (CONFIDENCE_KM * CONFIDENCE_KM));
      }
    }
    const small = document.createElement("canvas");
    small.width = this.cols;
    small.height = this.rows;
    const sctx = small.getContext("2d")!;
    const image = sctx.createImageData(this.cols, this.rows);
    for (let k = 0; k < n; k++) {
      const t = this.gt[k];
      if (Number.isNaN(t)) continue;
      const [r, g, b] = temperatureColor(t);
      image.data[k * 4] = r;
      image.data[k * 4 + 1] = g;
      image.data[k * 4 + 2] = b;
      image.data[k * 4 + 3] = Math.round(120 * this.gc[k]);
    }
    sctx.putImageData(image, 0, 0);
    const ctx = this.tempCanvas.getContext("2d")!;
    ctx.setTransform(this.dpr, 0, 0, this.dpr, 0, 0);
    ctx.clearRect(0, 0, this.width, this.height);
    ctx.imageSmoothingEnabled = true;
    ctx.imageSmoothingQuality = "high";
    ctx.drawImage(small, -GRID_PX / 2, -GRID_PX / 2, this.cols * GRID_PX, this.rows * GRID_PX);
  }

  // ------------------------------------------------------------------ wind

  private updateView(): View | null {
    if (!this.width || !this.height) return null;
    const corner = (x: number, y: number) => {
      const p = this.map.unproject([x, y]);
      return [mercX(p.lng), mercY(p.lat)];
    };
    const [m0x, m0y] = corner(0, 0);
    const [m1x, m1y] = corner(this.width, 0);
    const [m2x, m2y] = corner(0, this.height);
    const e1x = m1x - m0x,
      e1y = m1y - m0y,
      e2x = m2x - m0x,
      e2y = m2y - m0y;
    const det = e1x * e2y - e2x * e1y;
    if (!det) return null;
    this.view = {
      m0x,
      m0y,
      e1x,
      e1y,
      e2x,
      e2y,
      inv: [e2y / det, -e2x / det, -e1y / det, e1x / det],
      pxPerMerc: this.width / Math.hypot(e1x, e1y),
    };
    return this.view;
  }

  private spawn(view: View, p?: Particle): Particle {
    const q = p ?? { xs: [], ys: [], age: 0, life: 0 };
    let mx = 0,
      my = 0;
    for (let tries = 0; tries < 8; tries++) {
      const fx = Math.random();
      const fy = Math.random();
      mx = view.m0x + fx * view.e1x + fy * view.e2x;
      my = view.m0y + fx * view.e1y + fy * view.e2y;
      if (this.windAt(latOf(my), lonOf(mx))[2] > 0.15) break;
    }
    q.xs = [mx];
    q.ys = [my];
    q.age = 0;
    q.life = 110 + Math.random() * 150; // 2–4 s
    if (this.reducedMotion) {
      // No motion: show each streak whole and still.
      for (let i = 0; i < TRAIL; i++) this.step(q, view);
    }
    return q;
  }

  /** Advance a particle one frame along the wind. */
  private step(p: Particle, view: View): number {
    const mx = p.xs[p.xs.length - 1];
    const my = p.ys[p.ys.length - 1];
    const [u, v, c] = this.windAt(latOf(my), lonOf(mx));
    const k = SPEED_PX / view.pxPerMerc;
    p.xs.push(mx + u * k);
    p.ys.push(my - v * k); // Mercator y grows southward
    if (p.xs.length > TRAIL) {
      p.xs.shift();
      p.ys.shift();
    }
    return c;
  }

  private tick = (): void => {
    this.frame = requestAnimationFrame(this.tick);
    this.draw(true);
  };

  private draw(advance = false): void {
    if (!this.wind || !this.samples.length) return;
    const view = this.updateView();
    if (!view) return;
    const target = Math.round(Math.min(MAX_PARTICLES, (this.width * this.height) / PARTICLE_AREA_PX));
    while (this.particles.length < target) {
      const p = this.spawn(view);
      p.age = Math.floor(Math.random() * p.life); // stagger births so nothing pulses in sync
      this.particles.push(p);
    }
    if (this.particles.length > target) this.particles.length = target;

    const [a, b, c, d] = view.inv;
    const toScreen = (mx: number, my: number): [number, number] => {
      const dx = mx - view.m0x;
      const dy = my - view.m0y;
      return [(a * dx + b * dy) * this.width, (c * dx + d * dy) * this.height];
    };

    // Batch strokes by opacity level: a handful of draw calls per frame.
    const LEVELS = 6;
    const heads = Array.from({ length: LEVELS }, () => new Path2D());
    const tails = Array.from({ length: LEVELS }, () => new Path2D());
    const margin = 40;
    for (const p of this.particles) {
      let conf = 1;
      if (advance && !this.reducedMotion) conf = this.step(p, view);
      else conf = this.windAt(latOf(p.ys[p.ys.length - 1]), lonOf(p.xs[p.xs.length - 1]))[2];
      if (advance) p.age++;
      const n = p.xs.length;
      const [hx, hy] = toScreen(p.xs[n - 1], p.ys[n - 1]);
      const off = hx < -margin || hy < -margin || hx > this.width + margin || hy > this.height + margin;
      if (p.age > p.life || off || conf < 0.08) {
        this.spawn(view, p);
        continue;
      }
      if (n < 2) continue;
      // Smooth envelope: fade in, hold, fade out — no popping.
      const env = Math.min(1, p.age / 25, (p.life - p.age) / 35);
      const level = Math.min(LEVELS - 1, Math.floor(env * conf * LEVELS));
      if (level < 1) continue;
      const mid = Math.floor(n / 2);
      let [px, py] = toScreen(p.xs[0], p.ys[0]);
      tails[level].moveTo(px, py);
      for (let i = 1; i < n; i++) {
        const [x, y] = toScreen(p.xs[i], p.ys[i]);
        if (i <= mid) tails[level].lineTo(x, y);
        else {
          if (i === mid + 1) heads[level].moveTo(px, py);
          heads[level].lineTo(x, y);
        }
        px = x;
        py = y;
      }
    }

    const ctx = this.flowCanvas.getContext("2d")!;
    ctx.setTransform(this.dpr, 0, 0, this.dpr, 0, 0);
    ctx.clearRect(0, 0, this.width, this.height);
    // Quieter close in, so the streaks never compete with the vessels.
    const zoomFade = Math.min(1, Math.max(0.3, (10.5 - this.map.getZoom()) / 3.5));
    ctx.lineCap = "round";
    ctx.lineJoin = "round";
    for (let l = 1; l < LEVELS; l++) {
      const alpha = l / (LEVELS - 1);
      // Older half: thin and faint; newer half: a little stronger. Reads as a tapered streak.
      ctx.lineWidth = 1.3;
      ctx.strokeStyle = `rgba(170, 205, 255, ${(alpha * 0.22 * zoomFade).toFixed(3)})`;
      ctx.stroke(tails[l]);
      ctx.lineWidth = 1.7;
      ctx.strokeStyle = `rgba(190, 220, 255, ${(alpha * 0.5 * zoomFade).toFixed(3)})`;
      ctx.stroke(heads[l]);
    }
  }
}
