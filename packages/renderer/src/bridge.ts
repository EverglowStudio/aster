import {
  LIMITS, PROTOCOL, ProtocolError, utf8Bytes,
  type DisplayAction, type DisplayView, type Position, type RejectReason, type RendererEvent, type TransferFrame,
} from "./protocol.ts";
import { applyPatch } from "./patch.ts";
import { parseEnvelope, parseTransferFrame } from "./validation.ts";

export interface RenderFrame extends Position { view: DisplayView }
export interface RendererState {
  frame: RenderFrame | null;
  error: RejectReason | "host-unavailable" | null;
}

type Begin = Extract<TransferFrame, { kind: "begin" }>;
interface Assembly { begin: Begin; parts: string[]; bytes: number }
export type ReceiveResult = "accepted" | "duplicate" | "stale" | "rejected";

function samePosition(a: Position, b: Position): boolean {
  return a.session === b.session && a.generation === b.generation && a.sequence === b.sequence;
}

/** An ephemeral display mirror. This has no business commands or persistence. */
export class RendererStore {
  private state: RendererState = { frame: null, error: null };
  private committed: RenderFrame | null = null;
  private generation = 0;
  private assembly: Assembly | null = null;
  private pendingCommit: TransferFrame | null = null;
  private requestedSnapshot = false;
  private closed = false;
  private readonly listeners = new Set<() => void>();
  private readonly beforeChange = new Set<() => void>();

  constructor(readonly session: string, private readonly post: (event: RendererEvent) => void) {}

  getSnapshot = (): RendererState => this.state;
  subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener);
    return () => { this.listeners.delete(listener); };
  };
  beforeUpdate = (listener: () => void): (() => void) => {
    this.beforeChange.add(listener);
    return () => { this.beforeChange.delete(listener); };
  };

  announceReady(): void { this.send({ protocol: PROTOCOL, kind: "ready", session: this.session, limits: LIMITS }); }

  private setState(state: RendererState): void {
    this.beforeChange.forEach((listener) => listener());
    this.state = state;
    this.listeners.forEach((listener) => listener());
  }

  private send(event: RendererEvent): void {
    if (this.closed) return;
    try { this.post(event); } catch {
      if (this.state.error !== "host-unavailable") this.setState({ ...this.state, error: "host-unavailable" });
    }
  }

  private ack(frame: TransferFrame): void {
    this.send({ protocol: PROTOCOL, kind: "ack", session: this.session, generation: frame.generation,
      sequence: frame.sequence, phase: frame.kind, index: frame.kind === "chunk" ? frame.index : null });
  }

  private reject(reason: RejectReason): ReceiveResult {
    this.assembly = null;
    this.setState({ ...this.state, error: reason });
    if (!this.requestedSnapshot) {
      this.requestedSnapshot = true;
      this.send({ protocol: PROTOCOL, kind: "requestSnapshot", session: this.session, generation: this.generation,
        sequence: this.committed?.generation === this.generation ? this.committed.sequence : 0, reason });
    }
    return "rejected";
  }

  receive = (input: unknown): ReceiveResult => {
    if (this.closed) return "stale";
    try {
      const frame = parseTransferFrame(input);
      if (frame.session !== this.session || frame.generation < this.generation) return "stale";
      if (frame.kind === "begin") return this.begin(frame);
      if (frame.generation !== this.generation) return this.reject("sequence-gap");
      if (this.committed && samePosition(frame, this.committed)) {
        if (frame.kind === "commit") this.ack(frame);
        return "duplicate";
      }
      if (this.committed?.generation === frame.generation && frame.sequence < this.committed.sequence) return "stale";
      if (this.pendingCommit) {
        if (samePosition(frame, this.pendingCommit) && frame.kind === "commit") return "duplicate";
        return this.reject("busy");
      }
      const assembly = this.assembly;
      if (!assembly || !samePosition(frame, assembly.begin)) return this.reject("sequence-gap");
      if (frame.kind === "chunk") return this.chunk(frame, assembly);
      return this.commit(frame, assembly);
    } catch (error) {
      return this.reject(error instanceof ProtocolError ? error.reason : "invalid-payload");
    }
  };

  private begin(frame: Begin): ReceiveResult {
    if (frame.generation > this.generation) {
      if (frame.payloadKind !== "snapshot") return this.reject("sequence-gap");
      this.generation = frame.generation;
      this.assembly = null;
      this.pendingCommit = null;
      this.requestedSnapshot = false;
      if (this.state.frame !== this.committed) this.setState({ frame: this.committed, error: null });
    }
    if (this.committed?.generation === frame.generation && frame.sequence <= this.committed.sequence) return "stale";
    if (this.pendingCommit) return this.reject("busy");
    if (this.assembly) {
      const previous = this.assembly.begin;
      if (samePosition(previous, frame) && previous.bytes === frame.bytes && previous.chunks === frame.chunks && previous.payloadKind === frame.payloadKind) {
        this.ack(frame);
        return "duplicate";
      }
      return this.reject("busy");
    }
    if (frame.payloadKind === "patch" && (!this.committed || this.committed.generation !== frame.generation || frame.sequence !== this.committed.sequence + 1)) {
      return this.reject("sequence-gap");
    }
    if (frame.bytes > frame.chunks * LIMITS.chunkBytes) return this.reject("limit-exceeded");
    this.assembly = { begin: frame, parts: [], bytes: 0 };
    this.ack(frame);
    return "accepted";
  }

  private chunk(frame: Extract<TransferFrame, { kind: "chunk" }>, assembly: Assembly): ReceiveResult {
    if (frame.index < assembly.parts.length) {
      if (assembly.parts[frame.index] !== frame.data) return this.reject("invalid-payload");
      this.ack(frame);
      return "duplicate";
    }
    if (frame.index !== assembly.parts.length || frame.index >= assembly.begin.chunks) return this.reject("sequence-gap");
    const bytes = assembly.bytes + utf8Bytes(frame.data);
    if (bytes > assembly.begin.bytes || bytes > LIMITS.payloadBytes) return this.reject("limit-exceeded");
    assembly.parts.push(frame.data);
    assembly.bytes = bytes;
    this.ack(frame);
    return "accepted";
  }

  private commit(frame: TransferFrame, assembly: Assembly): ReceiveResult {
    if (assembly.bytes !== assembly.begin.bytes || assembly.parts.length !== assembly.begin.chunks) return this.reject("invalid-payload");
    const json = assembly.parts.join("");
    this.assembly = null;
    assembly.parts.length = 0;
    const envelope = parseEnvelope(json);
    if (!samePosition(envelope, frame) || envelope.kind !== assembly.begin.payloadKind) return this.reject("invalid-payload");
    let view: DisplayView;
    if (envelope.kind === "snapshot") view = envelope.view;
    else {
      if (!this.committed || this.committed.generation !== envelope.generation || envelope.baseSequence !== this.committed.sequence
        || envelope.sequence !== envelope.baseSequence + 1) return this.reject("sequence-gap");
      view = applyPatch(this.committed.view, envelope);
    }
    this.pendingCommit = frame;
    this.requestedSnapshot = false;
    this.setState({ frame: { session: this.session, generation: frame.generation, sequence: frame.sequence, view }, error: null });
    return "accepted";
  }

  /** Called after React commits the complete view and restores its scroll position. */
  didCommit(frame: RenderFrame): void {
    if (!this.pendingCommit || !samePosition(this.pendingCommit, frame) || this.state.frame !== frame) return;
    const pending = this.pendingCommit;
    this.pendingCommit = null;
    this.committed = frame;
    this.ack(pending);
  }

  renderFailed(): void {
    this.pendingCommit = null;
    this.reject("render-failed");
  }

  action(action: DisplayAction): void {
    const frame = this.committed;
    if (!frame || frame.generation !== this.generation || this.pendingCommit || this.state.error) return;
    this.send({ protocol: PROTOCOL, kind: "action", session: this.session, generation: frame.generation, sequence: frame.sequence, action });
  }

  diagnostics(): { assemblingBytes: number; assemblingChunks: number; pendingCommit: boolean } {
    return { assemblingBytes: this.assembly?.bytes ?? 0, assemblingChunks: this.assembly?.parts.length ?? 0, pendingCommit: this.pendingCommit !== null };
  }

  close(): void {
    this.closed = true;
    this.assembly = null;
    this.pendingCommit = null;
    this.committed = null;
    this.state = { frame: null, error: null };
    this.listeners.clear();
    this.beforeChange.clear();
  }
}
