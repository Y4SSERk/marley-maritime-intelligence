// Live vessels from the /ws/live WebSocket, kept outside React: the map reads them directly and
// components re-render through useLive() only when a message arrives.

import { useSyncExternalStore } from "react";
import { liveUrl, type LiveMessage, type VesselSummary } from "./api";

export type LiveStatus = "connecting" | "live" | "reconnecting";

const MAX_RETRY_MS = 15_000;
// A socket can stay "open" with nothing behind it (e.g. the dev proxy lost the API while it restarted):
// without a snapshot soon after connecting, or with no message for a long time, drop it and reconnect.
const FIRST_MESSAGE_TIMEOUT_MS = 10_000;
const SILENCE_TIMEOUT_MS = 90_000;

export class LiveVessels {
  readonly vessels = new Map<number, VesselSummary>();
  status: LiveStatus = "connecting";
  lastMessageAt: number | null = null;
  /** Vessels changed by the last message; null after a snapshot (everything changed). */
  lastChanged: Set<number> | null = null;
  version = 0;
  /** When the next reconnect attempt is due (status "reconnecting"). */
  nextRetryAt: number | null = null;

  private listeners = new Set<() => void>();
  private socket: WebSocket | null = null;
  private retries = 0;
  private retryTimer: number | undefined;
  private watchdog: number | undefined;
  private stopped = false;

  start(): () => void {
    this.stopped = false;
    this.connect();
    const wake = () => {
      if (document.visibilityState === "visible" && this.status !== "live") this.retryNow();
    };
    window.addEventListener("online", wake);
    document.addEventListener("visibilitychange", wake);
    return () => {
      this.stopped = true;
      window.clearTimeout(this.retryTimer);
      window.clearTimeout(this.watchdog);
      window.removeEventListener("online", wake);
      document.removeEventListener("visibilitychange", wake);
      const socket = this.socket;
      this.socket = null;
      socket?.close();
    };
  }

  /** Reconnect now instead of waiting for the back-off. */
  retryNow(): void {
    if (this.stopped) return;
    this.retries = 0;
    this.reconnect(0);
  }

  subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  };

  getVersion = (): number => this.version;

  private connect(): void {
    window.clearTimeout(this.retryTimer);
    this.nextRetryAt = null;
    const socket = new WebSocket(liveUrl());
    this.socket = socket;
    this.arm(FIRST_MESSAGE_TIMEOUT_MS);
    socket.onmessage = (event) => {
      if (socket !== this.socket) return;
      this.arm(SILENCE_TIMEOUT_MS);
      this.apply(JSON.parse(event.data as string) as LiveMessage);
    };
    // An error is always followed by close; handle both the same way, once.
    socket.onerror = socket.onclose = () => {
      if (this.stopped || socket !== this.socket) return;
      this.reconnect();
    };
  }

  /** Watchdog: reconnect unless a message arrives within `ms`. */
  private arm(ms: number): void {
    window.clearTimeout(this.watchdog);
    const socket = this.socket;
    this.watchdog = window.setTimeout(() => {
      if (!this.stopped && socket === this.socket) this.reconnect();
    }, ms);
  }

  private reconnect(delay?: number): void {
    window.clearTimeout(this.watchdog);
    window.clearTimeout(this.retryTimer);
    const old = this.socket;
    this.socket = null; // ignore whatever the old socket does from now on
    old?.close();
    // Back off 1, 2, 4 ... 15 s; the snapshot after reconnecting replaces whatever was missed.
    const wait = delay ?? Math.min(MAX_RETRY_MS, 1000 * 2 ** this.retries++);
    this.nextRetryAt = Date.now() + wait;
    this.setStatus("reconnecting");
    this.retryTimer = window.setTimeout(() => this.connect(), wait);
  }

  private apply(message: LiveMessage): void {
    if (message.type === "snapshot") {
      this.vessels.clear();
      this.lastChanged = null;
    } else {
      this.lastChanged = new Set(message.vessels.map((v) => v.mmsi));
      for (const mmsi of message.removed) this.vessels.delete(mmsi);
    }
    for (const vessel of message.vessels) this.vessels.set(vessel.mmsi, vessel);
    this.retries = 0;
    this.lastMessageAt = Date.now();
    this.setStatus("live");
  }

  private setStatus(status: LiveStatus): void {
    this.status = status;
    this.version++;
    for (const listener of this.listeners) listener();
  }
}

/** Re-render on every live message; returns the store for reading. */
export function useLive(store: LiveVessels): LiveVessels {
  useSyncExternalStore(store.subscribe, store.getVersion);
  return store;
}
