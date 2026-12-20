import { defineConfig } from "vitest/config";

// Unit tests for the app's logic: API client, formatting, fleet statistics, weather, ports and the live feed
// store. No browser needed. React components and the canvas/MapLibre rendering in weatherOverlay.ts are left
// to the end-to-end test of the web app (tests/e2e); their pure helpers are tested here.
export default defineConfig({
  test: {
    include: ["src/**/*.test.ts"],
    coverage: {
      provider: "v8",
      include: ["src/**/*.ts"],
      exclude: ["src/**/__tests__/**", "src/weatherOverlay.ts"],
      reporter: ["text-summary"],
      thresholds: { lines: 85, branches: 70 },
    },
  },
});
