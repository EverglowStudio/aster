import {
  LIMITS, PROTOCOL, ProtocolError, assertPayloadSize, utf8Bytes,
  type Appearance, type Block, type Body, type DisplayView, type Envelope,
  type PatchOperation, type TransferFrame, type Turn, type TurnWindow,
} from "./protocol.ts";

function invalid(): never { throw new ProtocolError("invalid-payload"); }
function limit(): never { throw new ProtocolError("limit-exceeded"); }
type RecordValue = Record<string, unknown>;

function record(value: unknown): RecordValue {
  if (value === null || typeof value !== "object" || Array.isArray(value)) invalid();
  return value as RecordValue;
}

function keys(value: RecordValue, names: readonly string[]): void {
  if (Object.keys(value).some((key) => !names.includes(key))) invalid();
}

function text(value: unknown, max = LIMITS.payloadBytes): string {
  if (typeof value !== "string") invalid();
  if (value.length > max) limit();
  return value;
}

function id(value: unknown): string {
  const result = text(value, LIMITS.idLength);
  if (result.length === 0 || /[\u0000-\u001f\u007f]/u.test(result)) invalid();
  return result;
}

function nullableId(value: unknown): string | null { return value === null ? null : id(value); }
function label(value: unknown): string { return text(value, LIMITS.labelLength); }
function nullableLabel(value: unknown): string | null { return value === null ? null : label(value); }

function integer(value: unknown, min = 0, max = Number.MAX_SAFE_INTEGER): number {
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < min) invalid();
  if (value > max) limit();
  return value;
}

function oneOf<T extends string>(value: unknown, values: readonly T[]): T {
  if (typeof value !== "string" || !values.includes(value as T)) invalid();
  return value as T;
}

function array<T>(value: unknown, max: number, parse: (item: unknown) => T): T[] {
  if (!Array.isArray(value)) invalid();
  if (value.length > max) limit();
  return value.map(parse);
}

function unique(items: readonly { id: string }[]): void {
  if (new Set(items.map((item) => item.id)).size !== items.length) invalid();
}

function appearance(value: unknown): Appearance {
  const v = record(value);
  keys(v, ["theme", "font", "scale"]);
  if (typeof v.scale !== "number" || !Number.isFinite(v.scale) || v.scale < 0.85 || v.scale > 2) invalid();
  return { theme: oneOf(v.theme, ["system", "light", "dark"]), font: oneOf(v.font, ["system", "serif"]), scale: v.scale };
}

function block(value: unknown): Block {
  const v = record(value);
  const kind = oneOf(v.kind, ["markdown", "text", "code", "tool"]);
  const base = { id: id(v.id), text: text(v.text) };
  if (kind === "code") {
    keys(v, ["id", "kind", "text", "language"]);
    return { ...base, kind, language: text(v.language, 64) };
  }
  if (kind === "tool") {
    keys(v, ["id", "kind", "text", "title", "state"]);
    return { ...base, kind, title: label(v.title), state: oneOf(v.state, ["running", "complete", "interrupted", "error"]) };
  }
  keys(v, ["id", "kind", "text"]);
  return { ...base, kind };
}

function body(value: unknown): Body {
  const v = record(value);
  const state = oneOf(v.state, ["ready", "pending", "unavailable"]);
  if (state !== "ready") {
    keys(v, ["state", "message"]);
    return { state, message: label(v.message) };
  }
  keys(v, ["state", "blocks"]);
  const blocks = array(v.blocks, LIMITS.blocksPerBody, block);
  unique(blocks);
  return { state, blocks };
}

function turn(value: unknown): Turn {
  const v = record(value);
  keys(v, ["id", "role", "label", "timestamp", "state", "body"]);
  return {
    id: id(v.id), role: oneOf(v.role, ["user", "assistant", "system"]), label: label(v.label),
    timestamp: nullableLabel(v.timestamp), state: oneOf(v.state, ["pending", "streaming", "complete", "interrupted", "error"]),
    body: body(v.body),
  };
}

function windowInfo(value: unknown): TurnWindow {
  const v = record(value);
  keys(v, ["start", "total", "before", "after"]);
  return { start: integer(v.start), total: v.total === null ? null : integer(v.total), before: nullableId(v.before), after: nullableId(v.after) };
}

export function validateView(value: unknown): DisplayView {
  const v = record(value);
  const base = { id: id(v.id), title: label(v.title), subtitle: nullableLabel(v.subtitle), appearance: appearance(v.appearance) };
  const kind = oneOf(v.kind, ["conversation", "document"]);
  if (kind === "document") {
    keys(v, ["id", "title", "subtitle", "appearance", "kind", "body"]);
    return { ...base, kind, body: body(v.body) };
  }
  keys(v, ["id", "title", "subtitle", "appearance", "kind", "turns", "window"]);
  const turns = array(v.turns, LIMITS.turns, turn);
  unique(turns);
  const window = windowInfo(v.window);
  const end = window.start + turns.length;
  if (!Number.isSafeInteger(end) || (window.start === 0) !== (window.before === null)) invalid();
  if (window.total === null) {
    // A native keyset page has no total or reverse cursor. Its controls stay native.
    if (window.start !== 0 || window.before !== null || window.after !== null) invalid();
  } else if (end > window.total || (end === window.total) !== (window.after === null)) invalid();
  const blockCount = turns.reduce((total, item) => total + (item.body.state === "ready" ? item.body.blocks.length : 0), 0);
  if (blockCount > LIMITS.blocks) limit();
  return { ...base, kind, window, turns };
}

function operation(value: unknown): PatchOperation {
  const v = record(value);
  const kind = oneOf(v.kind, ["appendText", "replaceBlock", "replaceBody", "replaceTurn", "spliceTurns", "appearance"]);
  switch (kind) {
    case "appendText":
      keys(v, ["kind", "turnId", "blockId", "expectedBytes", "text"]);
      return { kind, turnId: nullableId(v.turnId), blockId: id(v.blockId), expectedBytes: integer(v.expectedBytes, 0, LIMITS.payloadBytes), text: text(v.text) };
    case "replaceBlock":
      keys(v, ["kind", "turnId", "block"]);
      return { kind, turnId: nullableId(v.turnId), block: block(v.block) };
    case "replaceBody":
      keys(v, ["kind", "turnId", "body"]);
      return { kind, turnId: nullableId(v.turnId), body: body(v.body) };
    case "replaceTurn":
      keys(v, ["kind", "turn"]);
      return { kind, turn: turn(v.turn) };
    case "spliceTurns":
      keys(v, ["kind", "index", "deleteCount", "turns", "window"]);
      return { kind, index: integer(v.index, 0, LIMITS.turns), deleteCount: integer(v.deleteCount, 0, LIMITS.turns),
        turns: array(v.turns, LIMITS.turns, turn), window: windowInfo(v.window) };
    case "appearance":
      keys(v, ["kind", "appearance"]);
      return { kind, appearance: appearance(v.appearance) };
  }
}

function identity(v: RecordValue) {
  if (v.protocol !== PROTOCOL) invalid();
  return { protocol: PROTOCOL, session: id(v.session), generation: integer(v.generation, 1), sequence: integer(v.sequence, 1) };
}

function parseJSON(json: string): unknown {
  try { return JSON.parse(json) as unknown; } catch { return invalid(); }
}

export function parseEnvelope(json: string): Envelope {
  assertPayloadSize(json);
  const v = record(parseJSON(json));
  const base = identity(v);
  if (v.kind === "snapshot") {
    keys(v, ["protocol", "session", "generation", "sequence", "kind", "view"]);
    return { ...base, kind: "snapshot", view: validateView(v.view) };
  }
  if (v.kind !== "patch") invalid();
  keys(v, ["protocol", "session", "generation", "sequence", "kind", "baseSequence", "operations"]);
  return { ...base, kind: "patch", baseSequence: integer(v.baseSequence, 1), operations: array(v.operations, LIMITS.operations, operation) };
}

export function parseTransferFrame(input: unknown): TransferFrame {
  if (typeof input !== "string") invalid();
  if (input.length > LIMITS.frameBytes || utf8Bytes(input) > LIMITS.frameBytes) limit();
  const v = record(parseJSON(input));
  const base = identity(v);
  switch (v.kind) {
    case "begin":
      keys(v, ["protocol", "session", "generation", "sequence", "kind", "payloadKind", "bytes", "chunks"]);
      return { ...base, kind: "begin", payloadKind: oneOf(v.payloadKind, ["snapshot", "patch"]),
        bytes: integer(v.bytes, 1, LIMITS.payloadBytes), chunks: integer(v.chunks, 1, LIMITS.chunks) };
    case "chunk": {
      keys(v, ["protocol", "session", "generation", "sequence", "kind", "index", "data"]);
      const data = text(v.data, LIMITS.chunkBytes);
      if (data.length === 0 || utf8Bytes(data) > LIMITS.chunkBytes) limit();
      // Chunks are independent UTF-8 strings, never halves of a surrogate pair.
      for (let i = 0; i < data.length; i += 1) {
        const code = data.charCodeAt(i);
        if (code >= 0xd800 && code <= 0xdbff) {
          const next = data.charCodeAt(++i);
          if (!(next >= 0xdc00 && next <= 0xdfff)) invalid();
        } else if (code >= 0xdc00 && code <= 0xdfff) invalid();
      }
      return { ...base, kind: "chunk", index: integer(v.index, 0, LIMITS.chunks - 1), data };
    }
    case "commit":
      keys(v, ["protocol", "session", "generation", "sequence", "kind"]);
      return { ...base, kind: "commit" };
    default: return invalid();
  }
}
