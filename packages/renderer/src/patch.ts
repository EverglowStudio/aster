import { ProtocolError, encodeEnvelope, utf8Bytes, type Body, type DisplayView, type Envelope, type PatchOperation } from "./protocol.ts";
import { validateView } from "./validation.ts";

function invalid(): never { throw new ProtocolError("invalid-patch"); }

function changeBody(view: DisplayView, turnId: string | null, update: (body: Body) => Body): DisplayView {
  if (view.kind === "document") {
    if (turnId !== null) invalid();
    return { ...view, body: update(view.body) };
  }
  if (!view.turns.some((turn) => turn.id === turnId)) invalid();
  return { ...view, turns: view.turns.map((turn) => turn.id === turnId ? { ...turn, body: update(turn.body) } : turn) };
}

function apply(view: DisplayView, operation: PatchOperation): DisplayView {
  switch (operation.kind) {
    case "appearance": return { ...view, appearance: operation.appearance };
    case "replaceBody": return changeBody(view, operation.turnId, () => operation.body);
    case "appendText":
    case "replaceBlock": return changeBody(view, operation.turnId, (body) => {
      const blockId = operation.kind === "appendText" ? operation.blockId : operation.block.id;
      if (body.state !== "ready" || !body.blocks.some((block) => block.id === blockId)) invalid();
      return { ...body, blocks: body.blocks.map((block) => {
        if (block.id !== blockId) return block;
        if (operation.kind === "replaceBlock") return operation.block;
        if (utf8Bytes(block.text) !== operation.expectedBytes) invalid();
        return { ...block, text: block.text + operation.text };
      }) };
    });
    case "replaceTurn":
      if (view.kind !== "conversation" || !view.turns.some((turn) => turn.id === operation.turn.id)) invalid();
      return { ...view, turns: view.turns.map((turn) => turn.id === operation.turn.id ? operation.turn : turn) };
    case "spliceTurns": {
      if (view.kind !== "conversation" || operation.index > view.turns.length || operation.index + operation.deleteCount > view.turns.length) invalid();
      const turns = [...view.turns];
      turns.splice(operation.index, operation.deleteCount, ...operation.turns);
      return { ...view, turns, window: operation.window };
    }
  }
}

export function applyPatch(view: DisplayView, envelope: Extract<Envelope, { kind: "patch" }>): DisplayView {
  const candidate = envelope.operations.reduce(apply, view);
  // Every intermediate operation is disposable. No mutation reaches the active view.
  validateView(candidate);
  // Small deltas cannot grow the materialized display past the snapshot budget.
  encodeEnvelope({ protocol: envelope.protocol, session: envelope.session, generation: envelope.generation,
    sequence: envelope.sequence, kind: "snapshot", view: candidate });
  return candidate;
}
