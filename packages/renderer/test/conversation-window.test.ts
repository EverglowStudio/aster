import { describe, expect, it } from "vitest";
import { conversation } from "../fixture/data.ts";
import { validateView } from "../src/validation.ts";
import { RendererStore } from "../src/bridge.ts";
import { Transfer } from "../src/transfer.ts";
import type { RendererEvent } from "../src/protocol.ts";

describe("native conversation windows", () => {
  it("accepts an unknown total without inventing a terminal count or a cursor", () => {
    const view = { ...conversation(), window: { start: 0, total: null, before: null, after: null } };
    expect(validateView(view)).toEqual(view);
    expect(() => validateView({ ...view, window: { ...view.window, after: "fabricated" } })).toThrow();
    expect(() => validateView({ ...view, window: { ...view.window, start: 1 } })).toThrow();
  });

  it("keeps the exact-count window invariants for existing renderer consumers", () => {
    const view = conversation();
    expect(() => validateView({ ...view, window: { ...view.window, total: 0 } })).toThrow();
    expect(() => validateView({ ...view, window: { ...view.window, total: -1 } })).toThrow();
  });

  it("keeps graph classification outside the typed display envelope", () => {
    const view = { ...conversation(), window: { start: 0, total: null, before: null, after: null } };
    expect(validateView(view).kind).toBe("conversation");
    expect(() => validateView({ ...view, kind: "metadata" })).toThrow();
    expect(() => validateView({ ...view, types: ["aster:conversation"] })).toThrow();
    expect(() => validateView({ ...view, turns: [{ ...view.turns[0]!, relation: "aster:contains" }] })).toThrow();
    expect(() => validateView({ ...view, body: { state: "ready", blocks: [] } })).toThrow();
  });

  it("transfers pending bodies and tags display actions with the committed position", () => {
    const events: RendererEvent[] = [];
    const store = new RendererStore("native", (event) => events.push(event));
    const original = conversation();
    const view = { ...original, window: { start: 0, total: null, before: null, after: null }, turns: [
      { ...original.turns[0]!, state: "pending" as const, body: { state: "pending" as const, message: "Body not downloaded" } },
    ] };
    const transfer = new Transfer({ protocol: 1, kind: "snapshot", session: store.session, generation: 1, sequence: 1, view });
    for (let i = 0; i <= transfer.chunkCount + 1; i++) store.receive(JSON.stringify(transfer.frame(i)));
    expect(events.some((event) => event.kind === "ack" && event.phase === "commit")).toBe(false);
    const frame = store.getSnapshot().frame!;
    expect(frame.view).toEqual(view);
    store.action({ kind: "copyCode", sourceId: view.turns[0]!.id, blockId: "b", text: "中文" });
    expect(events.some((event) => event.kind === "action")).toBe(false);
    store.didCommit(frame);
    expect(events.at(-1)).toMatchObject({ kind: "ack", phase: "commit" });
    store.action({ kind: "copyCode", sourceId: view.turns[0]!.id, blockId: "b", text: "中文" });
    expect(events.at(-1)).toMatchObject({ kind: "action", session: "native", generation: 1, sequence: 1,
      action: { sourceId: view.turns[0]!.id, text: "中文" } });
  });
});
