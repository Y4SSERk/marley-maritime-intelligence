import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

// In development the API runs on :8000 (docker compose --profile core). Proxying keeps one origin,
// exactly like production, where FastAPI serves this build itself.
const api = process.env.MARLEY_API ?? "http://localhost:8000";
const proxied = ["/vessels", "/ports", "/weather", "/agent", "/health"];

export default defineConfig({
  plugins: [react()],
  server: {
    port: 5173,
    proxy: {
      ...Object.fromEntries(proxied.map((path) => [path, api])),
      "/ws": { target: api.replace(/^http/, "ws"), ws: true },
    },
  },
  // MapLibre alone is ~1 MB minified.
  build: { sourcemap: false, chunkSizeWarningLimit: 1500 },
});
