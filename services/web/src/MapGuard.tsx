// Keeps the rest of the app usable when the map cannot run: MapLibre needs WebGL2, which old browsers,
// some locked-down work laptops, VMs and remote desktops lack. Without this guard its startup error
// unmounted the whole React tree and left a blank page, chat and sidebar included.

import { Component, type ReactNode } from "react";

/** True when the browser can create a WebGL2 context (what MapLibre 6 requires). */
export function supportsWebGL2(createCanvas: () => HTMLCanvasElement = () => document.createElement("canvas")): boolean {
  try {
    const gl = createCanvas().getContext("webgl2");
    gl?.getExtension("WEBGL_lose_context")?.loseContext(); // free the probe context at once
    return gl != null;
  } catch {
    return false;
  }
}

export function MapUnavailable({ reason }: { reason: string }) {
  return (
    <div className="map-unavailable" role="alert">
      <h2>The map can't be shown in this browser</h2>
      <p>{reason}</p>
      <p className="muted">
        Live vessels, the fleet statistics and the assistant still work. Try an up-to-date Chrome, Edge, Firefox or
        Safari with hardware acceleration turned on.
      </p>
    </div>
  );
}

interface Props {
  children: ReactNode;
}

/** Catches a map that fails after the WebGL2 check passed (driver refusal, lost context at startup). */
export class MapErrorBoundary extends Component<Props, { error: Error | null }> {
  state = { error: null as Error | null };

  static getDerivedStateFromError(error: Error) {
    return { error };
  }

  componentDidCatch(error: Error): void {
    console.error("Map failed to start:", error);
  }

  render() {
    if (this.state.error) return <MapUnavailable reason="The map failed to start on this device's graphics." />;
    return this.props.children;
  }
}

/** `supported`: the result of supportsWebGL2(), checked once by the caller (which also hides map-only controls). */
export function MapGuard({ supported, children }: Props & { supported: boolean }) {
  if (!supported) return <MapUnavailable reason="It needs WebGL2, which this browser does not provide." />;
  return <MapErrorBoundary>{children}</MapErrorBoundary>;
}
