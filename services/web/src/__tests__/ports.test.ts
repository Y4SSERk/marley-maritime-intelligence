import { afterEach, describe, expect, it, vi } from "vitest";

const BERGEN = { port_id: "NOBGO", name: "Bergen", lat: 60.39, lon: 5.32, aliases: ["BERGEN"] };

afterEach(() => {
  vi.unstubAllGlobals();
  vi.resetModules(); // ports.ts caches at module level
});

describe("ports", () => {
  it("resolves the predicted port first, then the crew destination by id or alias", async () => {
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue({ ok: true, json: () => Promise.resolve([BERGEN]) }));
    const { loadPorts, resolvePort } = await import("../ports");
    expect(await loadPorts()).toEqual([BERGEN]);
    expect(resolvePort("NOBGO", null)?.name).toBe("Bergen");
    expect(resolvePort(null, " bergen ")?.port_id).toBe("NOBGO");
    expect(resolvePort(null, "nobgo")?.port_id).toBe("NOBGO");
    expect(resolvePort("XXXXX", "NOWHERE")).toBeUndefined();
    expect(resolvePort(null, null)).toBeUndefined();
  });

  it("loads once, and retries after a failure", async () => {
    const fetchMock = vi
      .fn()
      .mockResolvedValueOnce({ ok: false, status: 503, statusText: "Unavailable", json: () => Promise.resolve({}) })
      .mockResolvedValue({ ok: true, json: () => Promise.resolve([BERGEN]) });
    vi.stubGlobal("fetch", fetchMock);
    const { loadPorts } = await import("../ports");
    await expect(loadPorts()).rejects.toMatchObject({ status: 503 });
    await loadPorts();
    await loadPorts();
    expect(fetchMock).toHaveBeenCalledTimes(2);
  });
});
