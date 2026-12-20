import { describe, expect, it } from "vitest";
import { fleetStats } from "../stats";
import { at, NOW, vessel } from "./fixtures";

describe("fleetStats", () => {
  it("counts movement, status and categories", () => {
    const stats = fleetStats(
      [
        vessel(1, { sog: 10 }),
        vessel(2, { sog: 20, ship_type: 84 }),
        vessel(3, { sog: 0, nav_status: 5 }),
        vessel(4, { sog: 0, nav_status: 1, ship_type: 30 }),
      ],
      NOW,
    );
    expect(stats.total).toBe(4);
    expect(stats.underWay).toBe(2);
    expect(stats.moored).toBe(1);
    expect(stats.anchored).toBe(1);
    expect(stats.avgSpeed).toBe(15);
    expect(stats.maxSpeed).toBe(20);
    expect(stats.categories.cargo).toBe(2);
    expect(stats.categories.tanker).toBe(1);
    expect(stats.categories.fishing).toBe(1);
    expect(stats.speedBins.reduce((sum, bin) => sum + bin.count, 0)).toBe(2);
  });

  it("prefers a fresh MARLEY ETA, falls back to a plausible crew ETA, ignores stale ones", () => {
    const stats = fleetStats(
      [
        // fresh prediction in 90 min; crew says 150 min: a +1 h gap
        vessel(1, { destination: "BERGEN", destination_port_id: "NOBGO", eta_predicted: at(90),
          predicted_at: at(-2), ais_eta: at(150) }),
        // prediction from a finished voyage (older than 30 min): crew ETA in 5 h is used instead
        vessel(2, { destination: "OSLO", eta_predicted: at(30), predicted_at: at(-45), ais_eta: at(300) }),
        // crew ETA weeks ahead: stale, not counted
        vessel(3, { destination: "TROMSO", ais_eta: at(40 * 1440) }),
        // crew ETA without a destination: not usable
        vessel(4, { ais_eta: at(60) }),
      ],
      NOW,
    );
    expect(stats.withPrediction).toBe(1);
    expect(stats.withAisEta).toBe(2);
    expect(stats.arriving6h).toBe(2);
    expect(stats.arriving24h).toBe(2);
    expect(stats.upcoming.map((v) => [v.mmsi, v.source])).toEqual([
      [1, "marley"],
      [2, "ais"],
    ]);
    expect(stats.arrivalsByHour[1]).toMatchObject({ marley: 1, ais: 0 });
    expect(stats.arrivalsByHour[5]).toMatchObject({ marley: 0, ais: 1 });
    expect(stats.destinations).toEqual([
      { key: "NOBGO", count: 1 },
      { key: "OSLO", count: 1 },
    ]);
    expect(stats.medianAbsGapMin).toBe(60);
    expect(stats.etaGaps.find((bin) => bin.count)?.label).toBe("1…3");
    expect(stats.freshPredictionsPct).toBe(100);
  });

  it("is empty-safe", () => {
    const stats = fleetStats([], NOW);
    expect(stats.total).toBe(0);
    expect(stats.avgSpeed).toBeNull();
    expect(stats.medianAbsGapMin).toBeNull();
    expect(stats.freshPredictionsPct).toBeNull();
  });
});
