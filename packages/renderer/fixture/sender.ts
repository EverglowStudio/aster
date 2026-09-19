import { PROTOCOL, encodeEnvelope, type Ack, type DisplayView, type Envelope, type PatchOperation, type TransferFrame } from "../src/protocol.ts";
import { Transfer } from "../src/transfer.ts";

interface Pending { transfer: Transfer; ordinal: number }

/** Executable host-side transport reference, not an Agent or Rust implementation. */
export class FixtureSender {
  private session = "";
  private generation = 0;
  private sequence = 0;
  private current: DisplayView | null = null;
  private pending: Pending | null = null;
  private dirty = false;
  private sent = 0;
  private coalesced = 0;

  constructor(private readonly deliver: (json: string) => void, private readonly notify: () => void = () => {}) {}

  bind(session: string): void {
    if (this.session === session) { this.retry(); return; }
    this.session = session;
    this.generation = 1;
    this.sequence = 0;
    this.pending = null;
    this.dirty = false;
    if (this.current) this.start();
  }

  publish(view: DisplayView, operations?: readonly PatchOperation[]): void {
    // The coalesced replacement obeys the same bound as the in-flight transfer.
    encodeEnvelope({ protocol: PROTOCOL, session: this.session || "unbound", generation: this.generation || 1, sequence: this.sequence + 1, kind: "snapshot", view });
    this.current = view;
    if (this.pending) {
      this.dirty = true;
      this.coalesced += 1;
      this.notify();
    } else if (this.session) this.start(operations);
  }

  private start(operations?: readonly PatchOperation[]): void {
    if (!this.current) return;
    const base = { protocol: PROTOCOL, session: this.session, generation: this.generation, sequence: this.sequence + 1 };
    const envelope: Envelope = operations && this.sequence > 0
      ? { ...base, kind: "patch", baseSequence: this.sequence, operations }
      : { ...base, kind: "snapshot", view: this.current };
    const transfer = new Transfer(envelope);
    this.sequence = base.sequence;
    this.pending = { transfer, ordinal: 0 };
    this.dirty = false;
    this.send();
  }

  private send(): void {
    const pending = this.pending;
    if (!pending) return;
    const ordinal = pending.ordinal;
    const frame = pending.transfer.frame(ordinal);
    // Native message delivery is asynchronous. Superseded generations never leak out.
    queueMicrotask(() => {
      if (this.pending !== pending || pending.ordinal !== ordinal) return;
      this.sent += 1;
      this.deliver(JSON.stringify(frame));
      this.notify();
    });
  }

  acknowledge(ack: Ack): void {
    const pending = this.pending;
    if (!pending) return;
    const frame = pending.transfer.frame(pending.ordinal);
    if (ack.session !== frame.session || ack.generation !== frame.generation || ack.sequence !== frame.sequence
      || ack.phase !== frame.kind || ack.index !== (frame.kind === "chunk" ? frame.index : null)) return;
    if (frame.kind === "commit") {
      this.pending = null;
      if (this.dirty) this.start();
    } else {
      pending.ordinal += 1;
      this.send();
    }
    this.notify();
  }

  retry(): void { this.send(); }

  resync(): void {
    if (!this.session) return;
    this.generation += 1;
    this.sequence = 0;
    this.pending = null;
    this.start();
  }

  get pendingFrame(): TransferFrame | null { return this.pending?.transfer.frame(this.pending.ordinal) ?? null; }

  diagnostics() {
    return { session: this.session, generation: this.generation, sequence: this.sequence, unacknowledged: this.pending ? 1 : 0,
      pendingBytes: this.pending?.transfer.bytes ?? 0, dirty: this.dirty, sent: this.sent, coalesced: this.coalesced };
  }

  close(): void { this.pending = null; this.current = null; this.dirty = false; }
}
