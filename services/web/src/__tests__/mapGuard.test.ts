import { describe, expect, it, vi } from "vitest";
import { MapErrorBoundary, supportsWebGL2 } from "../MapGuard";

const canvas = (getContext: () => unknown) => () => ({ getContext }) as unknown as HTMLCanvasElement;

describe("supportsWebGL2", () => {
  it("is true when a WebGL2 context can be created, and frees the probe context", () => {
    const loseContext = vi.fn();
    const gl = { getExtension: (name: string) => (name === "WEBGL_lose_context" ? { loseContext } : null) };
    expect(supportsWebGL2(canvas(() => gl))).toBe(true);
    expect(loseContext).toHaveBeenCalledOnce();
  });

  it("is false without WebGL2, or when the browser throws", () => {
    expect(supportsWebGL2(canvas(() => null))).toBe(false);
    expect(
      supportsWebGL2(
        canvas(() => {
          throw new Error("blocked");
        }),
      ),
    ).toBe(false);
  });
});

describe("MapErrorBoundary", () => {
  it("turns a map startup error into the fallback state", () => {
    const error = new Error("GPUInitializationError");
    expect(MapErrorBoundary.getDerivedStateFromError(error)).toEqual({ error });
  });
});
