// Reference ports (/ports), loaded once and shared by the map and the vessel panel.

import { api, type Port } from "./api";

const byId = new Map<string, Port>();
const byAlias = new Map<string, Port>();
let loading: Promise<Port[]> | null = null;

export function loadPorts(): Promise<Port[]> {
  loading ??= api
    .ports()
    .then((ports) => {
      for (const port of ports) {
        byId.set(port.port_id, port);
        for (const alias of port.aliases) byAlias.set(alias, port);
      }
      return ports;
    })
    .catch((error: unknown) => {
      loading = null; // try again next time
      throw error;
    });
  return loading;
}

/** Predicted destination first, else the crew-typed AIS destination (same rule as the API's resolve_port). */
export function resolvePort(portId: string | null, destination: string | null): Port | undefined {
  if (portId && byId.has(portId)) return byId.get(portId);
  const text = destination?.trim().toUpperCase();
  return text ? (byId.get(text) ?? byAlias.get(text)) : undefined;
}
