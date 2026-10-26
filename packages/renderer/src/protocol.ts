export const PROTOCOL = 1 as const;
export const LIMITS = Object.freeze({
  payloadBytes: 8 * 1024 * 1024,
  chunkBytes: 256 * 1024,
  frameBytes: 2 * 1024 * 1024,
  chunks: 64,
  turns: 128,
  blocks: 512,
  blocksPerBody: 256,
  operations: 256,
  idLength: 256,
  labelLength: 512,
});

export interface Appearance {
  theme: "system" | "light" | "dark";
  font: "system" | "serif";
  scale: number;
}

export type Block =
  | { id: string; kind: "markdown" | "text"; text: string }
  | { id: string; kind: "code"; text: string; language: string }
  | { id: string; kind: "tool"; text: string; title: string; state: "running" | "complete" | "interrupted" | "error" };

export type Body =
  | { state: "ready"; blocks: readonly Block[] }
  | { state: "pending" | "unavailable"; message: string };

export interface Turn {
  id: string;
  role: "user" | "assistant" | "system";
  label: string;
  timestamp: string | null;
  state: "pending" | "streaming" | "complete" | "interrupted" | "error";
  body: Body;
}

export interface TurnWindow {
  start: number;
  total: number | null;
  before: string | null;
  after: string | null;
}

interface ViewBase {
  id: string;
  title: string;
  subtitle: string | null;
  appearance: Appearance;
}

// View discriminants belong to the display protocol. Rust resolves dynamic Item
// types and contains/causes relations before passing these bounded turn rows.
export interface ConversationView extends ViewBase {
  kind: "conversation";
  window: TurnWindow;
  turns: readonly Turn[];
}

export interface DocumentView extends ViewBase {
  kind: "document";
  body: Body;
}

export type DisplayView = ConversationView | DocumentView;

export type PatchOperation =
  | { kind: "appendText"; turnId: string | null; blockId: string; expectedBytes: number; text: string }
  | { kind: "replaceBlock"; turnId: string | null; block: Block }
  | { kind: "replaceBody"; turnId: string | null; body: Body }
  | { kind: "replaceTurn"; turn: Turn }
  | { kind: "spliceTurns"; index: number; deleteCount: number; turns: readonly Turn[]; window: TurnWindow }
  | { kind: "appearance"; appearance: Appearance };

export interface Position {
  session: string;
  generation: number;
  sequence: number;
}

interface EnvelopeBase extends Position { protocol: typeof PROTOCOL }

export type Envelope = EnvelopeBase & (
  | { kind: "snapshot"; view: DisplayView }
  | { kind: "patch"; baseSequence: number; operations: readonly PatchOperation[] }
);

export type TransferFrame = EnvelopeBase & (
  | { kind: "begin"; payloadKind: Envelope["kind"]; bytes: number; chunks: number }
  | { kind: "chunk"; index: number; data: string }
  | { kind: "commit" }
);

export type Ack = Position & {
  protocol: typeof PROTOCOL;
  kind: "ack";
  phase: TransferFrame["kind"];
  index: number | null;
};

export type RejectReason = "invalid-payload" | "limit-exceeded" | "sequence-gap" | "invalid-patch" | "busy" | "render-failed";
export type DisplayAction =
  | { kind: "openLink"; sourceId: string; href: string }
  | { kind: "copyCode"; sourceId: string; blockId: string; text: string }
  | { kind: "window"; sourceId: string; direction: "before" | "after" | "latest"; cursor: string | null };

export type RendererEvent =
  | { protocol: typeof PROTOCOL; kind: "ready"; session: string; limits: typeof LIMITS }
  | Ack
  | ({ protocol: typeof PROTOCOL; kind: "requestSnapshot"; reason: RejectReason } & Position)
  | ({ protocol: typeof PROTOCOL; kind: "action"; action: DisplayAction } & Position);

export class ProtocolError extends Error {
  constructor(public readonly reason: RejectReason) { super(reason); }
}

export function utf8Bytes(text: string): number { return new TextEncoder().encode(text).byteLength; }

export function encodeEnvelope(envelope: Envelope): string {
  const json = JSON.stringify(envelope);
  assertPayloadSize(json);
  return json;
}

export function assertPayloadSize(json: string): void {
  if (json.length > LIMITS.payloadBytes || utf8Bytes(json) > LIMITS.payloadBytes) {
    throw new ProtocolError("limit-exceeded");
  }
}
