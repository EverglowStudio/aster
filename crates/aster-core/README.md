# Aster Core

Conversation organization metadata remains version 1. Conversation bodies use
version 2, independently of Weft's unchanged Item and body storage schemas.
Version 1 conversation bodies are rejected with `ConversationError::Schema`.
There is no migration, compatibility reader or implicit upgrade. Existing live
databases and pending commands must remain preserved without automatic replay;
product validation requires an explicitly fresh database and profile, and readers
and writers must be rebuilt together, including the Apple consumer.

The body retains every source event receipt as
`event_segments[segment_start][event_id] = { sequence, digest }`. Segment starts
are the canonical decimal strings `1`, `4097`, `8193`, and so on. Each segment
contains at most 4096 consecutive receipts; every segment before the last is
full. The writer never changes a sealed prefix. A global index checks exact
replays and rejects reuse of an old event ID with another payload or sequence,
including across segment boundaries. No old digest is evicted and an old sequence
alone is never sufficient evidence of success. Raw body replication carries the
complete receipts, so another replica can perform the same checks.

This deliberately changes the earlier **4096 events per turn** contract into
**4096 receipts per segment**. It does not preserve the earlier lifetime event
limit. Segments are fixed structural units, not physically paged body reads, and
each segment does not receive another allocation of the whole-body budget.
The decoded tree and its receipt index are still bounded by the existing shared
limits: 4 MiB of all Text values, 8 MiB of serialized projection, 65536 nodes and
the existing depth bound. Rust containers and temporary clones have additional
memory overhead; 8 MiB is not a process RSS claim. The existing 64 MiB history,
4096 raw batches and operation limits remain enforced by Weft.

Publication still accepts at most 32 original events, performs at most 32 steps
and emits at most 256 mutations per command. Segment creation counts toward the
same mutation budget. A whole-batch semantic and projection preflight rejects
an oversized candidate before writing any prefix. Content, receipts, the sequence
cursor and publication markers share each existing body transaction. Large
events still resume through the original durable pending-event cursor; earlier
successful commands are not described as an atomic multi-command transaction.
The runtime continues to stage original events before publication and ACK the
original outbox rows only afterward. No schema, queue, retry policy or deadline
in the execution runtime changes with this body layout.

Direct contracts in `tests/support/receipt_segments.rs` cover the actual
4070-plus-32 boundary, unchanged sealed receipts, full identity/digest replay
after SQLite reopen and raw replication, invalid segments, metadata version 1,
strict rejection of old bodies and atomic whole-body capacity errors. Runtime
contracts use a real stdio peer with 4100 separate deltas before its original
control response, and independently reopen both the stage-before-body and
body-before-outbox-ACK commit windows. The peer is synthetic protocol evidence,
not evidence of a successful model-provider or product run.
