// Live vessels from the /ws/live WebSocket, kept outside React: the map reads them directly and
// components re-render through useLive() only when a message arrives.

import { useSyncExternalStore } from "react";
import { liveUrl, type LiveMessage, type VesselSummary } from "./api";

export type LiveStatus = "connecting" | "live" | "reconnecting";

const MAX_RETRY_MS = 15_000;

export class LiveVessels {
  readonly vessels = new Map<number, VesselSummary>();
  status: LiveStatus = "connecting";
  lastMessageAt: number | null = null;
  /** Vessels changed by the last message; null after a snapshot (everything changed). */
  lastChanged: Set<number> | null = null;
  version = 0;

  private listeners = new Set<() => void>();
  private socket: WebSocket | null = null;
  private retries = 0;
  private retryTimer: number | undefined;
  private stopped = false;

  start(): () => void {
    this.stopped = false;
    this.connect();
    return () => {
      this.stopped = true;
      window.clearTimeout(this.retryTimer);
      this.socket?.close();
    };
  }

  subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  };

  getVersion = (): number => this.version;

  private connect(): void {
    const socket = new WebSocket(liveUrl());
    this.socket = socket;
    socket.onmessage = (event) => this.apply(JSON.parse(event.data as string) as LiveMessage);
    socket.onclose = () => {
      if (this.stopped || socket !== this.socket) return;
      this.setStatus("reconnecting");
      // Back off 1, 2, 4 ... 15 s; the snapshot after reconnecting replaces whatever was missed.
      const delay = Math.min(MAX_RETRY_MS, 1000 * 2 ** this.retries++);
      this.retryTimer = window.setTimeout(() => this.connect(), delay);
    };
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
