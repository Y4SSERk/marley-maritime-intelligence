import { describe, expect, it } from "vitest";
import { ago, formatDuration, isUnderWay, navStatusLabel, relative, vesselCategory } from "../format";

describe("vesselCategory", () => {
  it("groups AIS ship types like pipelines/transform/rules.py", () => {
    expect(vesselCategory(null)).toBe("other");
    expect(vesselCategory(30)).toBe("fishing");
    expect(vesselCategory(37)).toBe("leisure");
    expect(vesselCategory(45)).toBe("high_speed");
    expect(vesselCategory(52)).toBe("service");
    expect(vesselCategory(60)).toBe("passenger");
    expect(vesselCategory(79)).toBe("cargo");
    expect(vesselCategory(84)).toBe("tanker");
    expect(vesselCategory(99)).toBe("other");
  });
});

describe("isUnderWay", () => {
  it("matches the API rule: moving and not anchored, moored or aground", () => {
    expect(isUnderWay(10, 0)).toBe(true);
    expect(isUnderWay(10, null)).toBe(true);
    expect(isUnderWay(0.4, 0)).toBe(false);
    expect(isUnderWay(null, 0)).toBe(false);
    for (const status of [1, 5, 6]) expect(isUnderWay(10, status)).toBe(false);
  });
});

describe("navStatusLabel", () => {
  it("labels known statuses and leaves the rest empty", () => {
    expect(navStatusLabel(5)).toBe("Moored");
    expect(navStatusLabel(15)).toBeNull();
    expect(navStatusLabel(null)).toBeNull();
  });
});

describe("durations", () => {
  it("formats minutes, hours and days", () => {
    expect(formatDuration(0)).toBe("0 min");
    expect(formatDuration(59.6)).toBe("1 h 0 min");
    expect(formatDuration(125)).toBe("2 h 5 min");
    expect(formatDuration(-1500)).toBe("-1 d 1 h");
  });

  it("says when relative to now", () => {
    const now = Date.parse("2026-12-20T12:00:00Z");
    expect(relative("2026-12-20T14:05:00Z", now)).toBe("in 2 h 5 min");
    expect(relative("2026-12-20T11:48:00Z", now)).toBe("12 min ago");
    expect(relative("2026-12-20T12:00:20Z", now)).toBe("now");
    expect(relative(null, now)).toBe("");
    expect(ago("2026-12-20T11:59:30Z", now)).toBe("30 s ago");
    expect(ago("2026-12-20T13:00:00Z", now)).toBe("0 s ago"); // clock skew never goes negative
  });
});
