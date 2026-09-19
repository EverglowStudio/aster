import { describe, expect, it } from "vitest";
import { RendererStore } from "../src/bridge.ts";
import { LIMITS, PROTOCOL, ProtocolError, utf8Bytes, type DisplayView, type Envelope, type RendererEvent, type TransferFrame } from "../src/protocol.ts";
import { Transfer, chunkOffsets } from "../src/transfer.ts";
import { conversation, largeDocument } from "../fixture/data.ts";

function harness() {
  const events: RendererEvent[] = [];
  const store = new RendererStore("current-webview", (event) => events.push(event));
  const receive = (frame: TransferFrame) => store.receive(JSON.stringify(frame));
  const envelope = (view: DisplayView = conversation(), sequence = 1, generation = 1): Envelope => ({ protocol: PROTOCOL, session: store.session, generation, sequence, kind: "snapshot", view });
  const deliver = (message: Envelope, commitDOM = true) => {
    const transfer = new Transfer(message);
    let result;
    for (let ordinal = 0; ordinal <= transfer.chunkCount + 1; ordinal += 1) result = receive(transfer.frame(ordinal));
    const frame = store.getSnapshot().frame;
    if (commitDOM && frame) store.didCommit(frame);
    return result;
  };
  return { store, events, receive, envelope, deliver };
}

describe("bounded display transfer", () => {
  it("does not change the effective view until all chunks and commit arrive, and ACKs commit after DOM application", () => {
    const h = harness();
    h.deliver(h.envelope());
    const original = h.store.getSnapshot().frame;
    const transfer = new Transfer(h.envelope({ ...conversation(), title: "A complete new view" }, 2));
    h.receive(transfer.frame(0));
    for (let i = 1; i <= transfer.chunkCount; i += 1) h.receive(transfer.frame(i));
    expect(h.store.getSnapshot().frame).toBe(original);
    expect(h.store.diagnostics().assemblingBytes).toBe(transfer.bytes);
    h.receive(transfer.frame(transfer.chunkCount + 1));
    expect(h.events.filter((e) => e.kind === "ack" && e.phase === "commit")).toHaveLength(1);
    const frame = h.store.getSnapshot().frame!;
    expect(frame.view.title).toBe("A complete new view");
    expect(h.store.diagnostics()).toEqual({ assemblingBytes: 0, assemblingChunks: 0, pendingCommit: true });
    h.store.didCommit(frame);
    expect(h.events.at(-1)).toMatchObject({ kind: "ack", phase: "commit", sequence: 2, generation: 1 });
  });

  it("round-trips a Unicode document larger than 2 MiB without truncation", () => {
    const h = harness();
    const view = largeDocument();
    const transfer = new Transfer(h.envelope(view));
    expect(transfer.bytes).toBeGreaterThan(2 * 1024 * 1024);
    expect(transfer.bytes).toBeLessThan(LIMITS.payloadBytes);
    expect(transfer.chunkCount).toBeGreaterThan(8);
    h.deliver(h.envelope(view));
    expect(h.store.getSnapshot().frame?.view).toEqual(view);
    expect(h.store.diagnostics().assemblingBytes).toBe(0);
  });

  it("splits only between Unicode code points and measures UTF-8, including wrapper escaping", () => {
    const value = "x".repeat(LIMITS.chunkBytes - 1) + "🌿中文".repeat(80_000);
    const offsets = chunkOffsets(value);
    const pieces = offsets.slice(0, -1).map((offset, index) => value.slice(offset, offsets[index + 1]));
    expect(pieces[0]?.length).toBe(LIMITS.chunkBytes - 1);
    expect(pieces.join("")).toBe(value);
    for (const piece of pieces) {
      expect(utf8Bytes(piece)).toBeLessThanOrEqual(LIMITS.chunkBytes);
      expect(new TextDecoder("utf-8", { fatal: true }).decode(new TextEncoder().encode(piece))).toBe(piece);
    }
    const h = harness();
    const transfer = new Transfer(h.envelope({ ...largeDocument(), body: { state: "ready", blocks: [{ id: "quoted", kind: "text", text: '\u0000"\\'.repeat(100_000) }] } }));
    for (let i = 0; i <= transfer.chunkCount + 1; i += 1) expect(utf8Bytes(JSON.stringify(transfer.frame(i)))).toBeLessThanOrEqual(LIMITS.frameBytes);
    h.deliver(h.envelope({ ...conversation(), title: "中文 🌿" }));
    expect(h.store.getSnapshot().frame?.view.title).toBe("中文 🌿");
  });

  it("re-ACKs duplicate chunks and commit without double appending", () => {
    const h = harness();
    const transfer = new Transfer(h.envelope());
    expect(h.receive(transfer.frame(0))).toBe("accepted");
    expect(h.receive(transfer.frame(0))).toBe("duplicate");
    for (let i = 1; i <= transfer.chunkCount; i += 1) {
      h.receive(transfer.frame(i));
      expect(h.receive(transfer.frame(i))).toBe("duplicate");
    }
    const commit = transfer.frame(transfer.chunkCount + 1);
    h.receive(commit);
    expect(h.receive(commit)).toBe("duplicate");
    expect(h.events.some((event) => event.kind === "ack" && event.phase === "commit")).toBe(false);
    h.store.didCommit(h.store.getSnapshot().frame!);
    expect(h.receive(commit)).toBe("duplicate");
    expect(h.events.filter((event) => event.kind === "ack" && event.phase === "commit")).toHaveLength(2);
    expect(h.store.getSnapshot().frame?.view).toEqual(conversation());
  });

  it("discards incomplete and old generations while keeping the last committed view", () => {
    const h = harness();
    h.deliver(h.envelope());
    const old = new Transfer(h.envelope(largeDocument(), 2));
    h.receive(old.frame(0));
    h.receive(old.frame(1));
    expect(h.store.diagnostics().assemblingBytes).toBeGreaterThan(0);
    const newer = new Transfer(h.envelope({ ...conversation(), title: "Reconnected" }, 1, 2));
    h.receive(newer.frame(0));
    expect(h.store.diagnostics().assemblingBytes).toBe(0);
    expect(h.store.getSnapshot().frame?.view.title).toBe(conversation().title);
    expect(h.receive(old.frame(2))).toBe("stale");
    expect(h.receive({ ...newer.frame(1), session: "destroyed-webview" })).toBe("stale");
    for (let i = 1; i <= newer.chunkCount + 1; i += 1) h.receive(newer.frame(i));
    h.store.didCommit(h.store.getSnapshot().frame!);
    expect(h.store.getSnapshot().frame?.view.title).toBe("Reconnected");
    expect(h.receive(old.frame(0))).toBe("stale");
  });

  it("rejects incomplete commit, out-of-order chunks, and oversized frames without replacing the last good content", () => {
    const h = harness();
    h.deliver(h.envelope());
    const original = h.store.getSnapshot().frame;
    const transfer = new Transfer(h.envelope(largeDocument(), 2));
    h.receive(transfer.frame(0));
    expect(h.receive(transfer.frame(transfer.chunkCount + 1))).toBe("rejected");
    expect(h.store.getSnapshot().frame).toBe(original);
    h.receive(transfer.frame(0));
    expect(h.receive(transfer.frame(2))).toBe("rejected");
    h.receive(transfer.frame(0));
    expect(h.receive({ ...transfer.frame(1), kind: "chunk", index: 0, data: "🌿".repeat(LIMITS.chunkBytes / 4 + 1) })).toBe("rejected");
    expect(h.store.receive("x".repeat(LIMITS.frameBytes + 1))).toBe("rejected");
    expect(h.store.getSnapshot().frame).toBe(original);
    expect(h.store.diagnostics().assemblingBytes).toBe(0);
    expect(h.events.filter((event) => event.kind === "requestSnapshot")).toHaveLength(1);
  });

  it("rejects an over-budget begin and unpaired UTF-16 fragments", () => {
    const h = harness();
    const transfer = new Transfer(h.envelope());
    expect(h.receive({ ...transfer.position, kind: "begin", payloadKind: "snapshot", bytes: LIMITS.payloadBytes + 1, chunks: 64 })).toBe("rejected");
    h.receive(transfer.frame(0));
    expect(h.receive({ ...transfer.position, kind: "chunk", index: 0, data: "\ud83c" })).toBe("rejected");
    expect(h.store.diagnostics().assemblingBytes).toBe(0);
  });

  it("rejects a conflicting chunk replay and a mismatched logical identity", () => {
    const h = harness();
    h.deliver(h.envelope());
    const original = h.store.getSnapshot().frame;
    const transfer = new Transfer(h.envelope(conversation(), 2));
    h.receive(transfer.frame(0));
    const chunk = transfer.frame(1);
    if (chunk.kind !== "chunk") throw new Error("Expected a chunk");
    h.receive(chunk);
    expect(h.receive({ ...chunk, data: chunk.data + " " })).toBe("rejected");
    expect(h.store.getSnapshot().frame).toBe(original);
    expect(h.store.diagnostics().assemblingBytes).toBe(0);
    const otherSession = new Transfer({ ...h.envelope(conversation(), 2), session: "other-page" });
    for (let ordinal = 0; ordinal <= otherSession.chunkCount + 1; ordinal += 1) {
      h.receive({ ...otherSession.frame(ordinal), session: h.store.session });
    }
    expect(h.store.getSnapshot().frame).toBe(original);
    expect(h.store.getSnapshot().error).toBe("invalid-payload");
  });

  it("has no second in-flight commit and frees assemblies on close", () => {
    const h = harness();
    h.deliver(h.envelope(), false);
    const pending = h.store.getSnapshot().frame;
    const next = new Transfer(h.envelope(conversation(), 2));
    expect(h.receive(next.frame(0))).toBe("rejected");
    expect(h.store.getSnapshot().frame).toBe(pending);
    h.store.close();
    expect(h.store.getSnapshot().frame).toBeNull();
    expect(h.store.diagnostics()).toEqual({ assemblingBytes: 0, assemblingChunks: 0, pendingCommit: false });
    expect(h.receive(next.frame(0))).toBe("stale");
  });
});

describe("display windows and atomic patches", () => {
  it("applies exact UTF-8 append patches and rejects a partial batch atomically", () => {
    const h = harness();
    const view = conversation();
    h.deliver(h.envelope(view));
    const body = view.turns.at(-1)!.body;
    if (body.state !== "ready") throw new Error("Expected ready fixture");
    const text = body.blocks[0]!.text;
    const patch: Envelope = { protocol: PROTOCOL, session: h.store.session, generation: 1, sequence: 2, kind: "patch", baseSequence: 1,
      operations: [{ kind: "appendText", turnId: "turn-4", blockId: "live", expectedBytes: utf8Bytes(text), text: " 中文🌿" }] };
    expect(h.deliver(patch)).toBe("accepted");
    const updated = h.store.getSnapshot().frame;
    expect(JSON.stringify(updated?.view)).toContain(text + " 中文🌿");
    const invalid: Envelope = { ...patch, sequence: 3, baseSequence: 2, operations: [
      { kind: "appendText", turnId: "turn-4", blockId: "live", expectedBytes: utf8Bytes(text + " 中文🌿"), text: " valid first part" },
      { kind: "appendText", turnId: "missing-turn", blockId: "live", expectedBytes: 0, text: " must not apply" },
    ] };
    expect(h.deliver(invalid)).toBe("rejected");
    expect(h.store.getSnapshot().frame).toBe(updated);
    expect(h.store.getSnapshot().error).toBe("invalid-patch");
    // Using JS string length instead of UTF-8 bytes must not accidentally append.
    expect(h.deliver({ ...patch, sequence: 3, baseSequence: 2, operations: [
      { kind: "appendText", turnId: "turn-4", blockId: "live", expectedBytes: (text + " 中文🌿").length, text: " wrong byte offset" },
    ] })).toBe("rejected");
    expect(h.store.getSnapshot().frame).toBe(updated);
  });

  it("rejects base sequence gaps and requires snapshots in a new generation", () => {
    const h = harness();
    h.deliver(h.envelope());
    const patch: Envelope = { protocol: PROTOCOL, session: h.store.session, generation: 1, sequence: 2, kind: "patch", baseSequence: 10, operations: [] };
    expect(h.deliver(patch)).toBe("rejected");
    expect(h.deliver({ ...patch, generation: 2, sequence: 1, baseSequence: 1 })).toBe("rejected");
    expect(h.store.getSnapshot().frame?.sequence).toBe(1);
  });

  it("enforces turn and block windows, duplicate IDs, and strict schema fields", () => {
    const cases: DisplayView[] = [
      { ...conversation(), turns: Array.from({ length: 129 }, (_, index) => ({ ...conversation().turns[0]!, id: String(index) })), window: { start: 0, total: 129, before: null, after: null } },
      { ...conversation(), turns: [conversation().turns[0]!, conversation().turns[0]!], window: { start: 0, total: 2, before: null, after: null } },
      { ...conversation(), window: { start: 4, total: 8, before: null, after: null } },
    ];
    for (const view of cases) {
      const h = harness();
      expect(h.deliver(h.envelope(view))).toBe("rejected");
      expect(h.store.getSnapshot().frame).toBeNull();
    }
    const h = harness();
    const invalidView = { ...conversation(), execute: "arbitrary-command" };
    expect(h.deliver(h.envelope(invalidView))).toBe("rejected");
  });

  it("bounds total blocks independently from per-body blocks and accepts a full 128-turn window", () => {
    const view = conversation();
    const turns = Array.from({ length: LIMITS.turns }, (_, index) => ({ ...view.turns[0]!, id: `turn-${index}` }));
    const h = harness();
    expect(h.deliver(h.envelope({ ...view, turns, window: { start: 0, total: 128, before: null, after: null } }))).toBe("accepted");
    const blocks = Array.from({ length: 171 }, (_, index) => ({ id: `block-${index}`, kind: "text" as const, text: "Small block" }));
    const tooMany = turns.slice(0, 3).map((turn) => ({ ...turn, body: { state: "ready" as const, blocks } }));
    expect(h.deliver(h.envelope({ ...view, turns: tooMany, window: { start: 0, total: 3, before: null, after: null } }, 2))).toBe("rejected");
    expect(h.store.getSnapshot().error).toBe("limit-exceeded");
    const document: DisplayView = { kind: "document", id: "document", title: "Blocks", subtitle: null, appearance: view.appearance,
      body: { state: "ready", blocks: [blocks[0]!, blocks[0]!] } };
    expect(h.deliver(h.envelope(document, 2))).toBe("rejected");
    expect(h.store.getSnapshot().error).toBe("invalid-payload");
    expect(h.deliver(h.envelope({ ...document, body: { state: "ready", blocks: Array.from({ length: 257 }, (_, index) => ({ id: String(index), kind: "text" as const, text: "" })) } }, 2))).toBe("rejected");
    expect(h.store.getSnapshot().error).toBe("limit-exceeded");
  });

  it("bounds cumulative patches by the full materialized snapshot, not only the delta", () => {
    const h = harness();
    const text = "a".repeat(LIMITS.payloadBytes - 4096);
    const view: DisplayView = { kind: "document", id: "budget", title: "Budget", subtitle: null, appearance: { theme: "light", font: "system", scale: 1 },
      body: { state: "ready", blocks: [{ id: "text", kind: "text", text }] } };
    h.deliver(h.envelope(view));
    const original = h.store.getSnapshot().frame;
    expect(h.deliver({ protocol: PROTOCOL, session: h.store.session, generation: 1, sequence: 2, kind: "patch", baseSequence: 1,
      operations: [{ kind: "appendText", turnId: null, blockId: "text", expectedBytes: utf8Bytes(text), text: "b".repeat(8192) }] })).toBe("rejected");
    expect(h.store.getSnapshot().frame).toBe(original);
    expect(h.store.getSnapshot().error).toBe("limit-exceeded");
    expect(() => new Transfer(h.envelope({ ...view, body: { state: "ready", blocks: [{ id: "text", kind: "text", text: "a".repeat(LIMITS.payloadBytes) }] } }))).toThrow(ProtocolError);
  });
});
