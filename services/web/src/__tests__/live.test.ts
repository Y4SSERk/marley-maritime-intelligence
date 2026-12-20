import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { LiveVessels } from "../live";
import { vessel } from "./fixtures";

class FakeSocket {
  static instances: FakeSocket[] = [];
  onmessage: ((event: { data: string }) => void) | null = null;
  onerror: (() => void) | null = null;
  onclose: (() => void) | null = null;
  closed = false;

  constructor(readonly url: string) {
    FakeSocket.instances.push(this);
  }

  close(): void {
    this.closed = true;
  }

  send(message: unknown): void {
    this.onmessage?.({ data: JSON.stringify(message) });
  }
}

const latest = () => FakeSocket.instances[FakeSocket.instances.length - 1];

beforeEach(() => {
  vi.useFakeTimers();
  FakeSocket.instances = [];
  vi.stubGlobal("WebSocket", FakeSocket);
  vi.stubGlobal("window", globalThis);
  vi.stubGlobal("location", { protocol: "https:", host: "marley.test" });
  vi.stubGlobal("document", { visibilityState: "visible", addEventListener() {}, removeEventListener() {} });
  vi.stubGlobal("addEventListener", () => {});
  vi.stubGlobal("removeEventListener", () => {});
});

afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

describe("LiveVessels", () => {
  it("applies a snapshot, then updates and removals", () => {
    const store = new LiveVessels();
    const stop = store.start();
    expect(latest().url).toBe("wss://marley.test/ws/live");
    expect(store.status).toBe("connecting");

    latest().send({ type: "snapshot", vessels: [vessel(1), vessel(2)] });
    expect(store.status).toBe("live");
    expect([...store.vessels.keys()]).toEqual([1, 2]);
    expect(store.lastChanged).toBeNull();

    latest().send({ type: "update", vessels: [vessel(3)], removed: [1] });
    expect([...store.vessels.keys()].sort()).toEqual([2, 3]);
    expect(store.lastChanged).toEqual(new Set([3]));
    stop();
    expect(latest().closed).toBe(true);
  });

  it("notifies subscribers on every message", () => {
    const store = new LiveVessels();
    const listener = vi.fn();
    store.subscribe(listener);
    const stop = store.start();
    latest().send({ type: "snapshot", vessels: [] });
    latest().send({ type: "update", vessels: [vessel(1)], removed: [] });
    expect(listener).toHaveBeenCalledTimes(2);
    expect(store.getVersion()).toBe(2);
    stop();
  });

  it("reconnects with back-off after the socket closes", () => {
    const store = new LiveVessels();
    const stop = store.start();
    latest().send({ type: "snapshot", vessels: [] });
    latest().onclose?.();
    expect(store.status).toBe("reconnecting");
    expect(FakeSocket.instances).toHaveLength(1);
    vi.advanceTimersByTime(1000);
    expect(FakeSocket.instances).toHaveLength(2);
    latest().onclose?.(); // second failure in a row: waits 2 s
    vi.advanceTimersByTime(1000);
    expect(FakeSocket.instances).toHaveLength(2);
    vi.advanceTimersByTime(1000);
    expect(FakeSocket.instances).toHaveLength(3);
    stop();
  });

  it("drops a socket that never sends its snapshot", () => {
    const store = new LiveVessels();
    const stop = store.start();
    const first = latest();
    vi.advanceTimersByTime(10_000);
    expect(first.closed).toBe(true);
    expect(store.status).toBe("reconnecting");
    stop();
  });

  it("ignores messages from a replaced socket", () => {
    const store = new LiveVessels();
    const stop = store.start();
    const old = latest();
    old.onclose?.();
    vi.advanceTimersByTime(1000);
    old.send({ type: "snapshot", vessels: [vessel(9)] });
    expect(store.vessels.size).toBe(0);
    stop();
  });
});
