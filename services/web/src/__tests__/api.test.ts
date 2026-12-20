import { afterEach, describe, expect, it, vi } from "vitest";
import { api, ApiError, liveUrl } from "../api";

function respond(status: number, body: unknown, statusText = "") {
  const fetchMock = vi.fn().mockResolvedValue({
    ok: status < 400,
    status,
    statusText,
    json: () => (body === undefined ? Promise.reject(new Error("no body")) : Promise.resolve(body)),
  });
  vi.stubGlobal("fetch", fetchMock);
  return fetchMock;
}

afterEach(() => vi.unstubAllGlobals());

describe("api", () => {
  it("builds query strings and encodes path parts", async () => {
    const fetchMock = respond(200, []);
    await api.track(257123456, 6);
    await api.arrivals("Ålesund");
    await api.weatherNear(60.4, 5.3, 30);
    expect(fetchMock.mock.calls.map(([path]) => path)).toEqual([
      "/vessels/257123456/track?hours=6",
      "/ports/%C3%85lesund/arrivals?hours_ahead=48&hours_back=24",
      "/weather/latest?lat=60.4&lon=5.3&radius_km=30",
    ]);
    expect(fetchMock.mock.calls[0][1].headers).toBeUndefined(); // GET: no body, no content type
  });

  it("posts chat questions as JSON", async () => {
    const fetchMock = respond(200, { answer: "hi", conversation_id: "c1", sources: [] });
    const answer = await api.chat("Where is NORDLYS?", null);
    expect(answer.answer).toBe("hi");
    const [path, init] = fetchMock.mock.calls[0];
    expect(path).toBe("/agent/chat");
    expect(init.method).toBe("POST");
    expect(init.headers).toEqual({ "Content-Type": "application/json" });
    expect(JSON.parse(init.body)).toEqual({ message: "Where is NORDLYS?", conversation_id: null });
  });

  it("raises ApiError with the server's detail, or the status text", async () => {
    respond(429, { detail: "Too many questions; wait a moment and ask again" });
    const limited = await api.chat("hi", null).catch((e: unknown) => e);
    expect(limited).toBeInstanceOf(ApiError);
    expect(limited).toMatchObject({ status: 429, message: "Too many questions; wait a moment and ask again" });

    respond(502, undefined, "Bad Gateway");
    await expect(api.ports()).rejects.toMatchObject({ status: 502, message: "Bad Gateway" });
  });

  it("uses wss behind https", () => {
    vi.stubGlobal("location", { protocol: "http:", host: "localhost:8000" });
    expect(liveUrl()).toBe("ws://localhost:8000/ws/live");
    vi.stubGlobal("location", { protocol: "https:", host: "marley.example" });
    expect(liveUrl()).toBe("wss://marley.example/ws/live");
  });
});
