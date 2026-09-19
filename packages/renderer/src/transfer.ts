import { LIMITS, ProtocolError, type Envelope, type TransferFrame, encodeEnvelope, utf8Bytes } from "./protocol.ts";

/** UTF-16 offsets at UTF-8 boundaries; the array has at most 65 entries. */
export function chunkOffsets(json: string): number[] {
  const offsets = [0];
  let bytes = 0;
  for (let offset = 0; offset < json.length;) {
    const point = json.codePointAt(offset)!;
    const width = point > 0xffff ? 2 : 1;
    const length = point <= 0x7f ? 1 : point <= 0x7ff ? 2 : point <= 0xffff ? 3 : 4;
    if (bytes + length > LIMITS.chunkBytes) {
      offsets.push(offset);
      bytes = 0;
    }
    bytes += length;
    offset += width;
  }
  offsets.push(json.length);
  if (offsets.length - 1 > LIMITS.chunks) throw new ProtocolError("limit-exceeded");
  return offsets;
}

/** Sender reference used by fixtures; the Swift host implements the same contract. */
export class Transfer {
  readonly json: string;
  readonly offsets: readonly number[];
  readonly bytes: number;
  readonly position: Pick<Envelope, "protocol" | "session" | "generation" | "sequence">;
  readonly kind: Envelope["kind"];
  constructor(envelope: Envelope) {
    this.json = encodeEnvelope(envelope);
    this.offsets = chunkOffsets(this.json);
    this.bytes = utf8Bytes(this.json);
    this.kind = envelope.kind;
    this.position = { protocol: envelope.protocol, session: envelope.session, generation: envelope.generation, sequence: envelope.sequence };
  }

  get chunkCount(): number { return this.offsets.length - 1; }

  frame(ordinal: number): TransferFrame {
    if (!Number.isInteger(ordinal) || ordinal < 0 || ordinal > this.chunkCount + 1) throw new ProtocolError("invalid-payload");
    if (ordinal === 0) return { ...this.position, kind: "begin", payloadKind: this.kind, bytes: this.bytes, chunks: this.chunkCount };
    if (ordinal === this.chunkCount + 1) return { ...this.position, kind: "commit" };
    return { ...this.position, kind: "chunk", index: ordinal - 1, data: this.json.slice(this.offsets[ordinal - 1], this.offsets[ordinal]) };
  }
}
