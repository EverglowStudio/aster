# Aster Core

`conversation::Conversations` uses Metadata content with `aster:conversation` and
Structured content with `aster:turn`. `aster:contains` and `aster:causes` are formal Edge relations.
Conversation listings query all matching identities; turn listings query contains
children with the turn type. Both use `Client::item_query(QueryItems)` so SQL
applies type and relation filters before pagination. Neither listing reads bodies.
Queries use `ItemQuery { scope, predicate, order }`, with a typed
`ItemPredicate::Filter` and an empty ordered key list for scope-default ordering.
Parent validation uses the always-true predicate so every assertion remains
visible, including invalid or duplicate endpoints. Query cursors use the current
canonical query format; rebuild consumers and hosts together and restart lists
instead of resuming cursors from an earlier interface.

The graph is authoritative. Every turn read checks one contains parent, zero or
one causes parent, and agreement with the immutable conversation/cause/node
metadata. A causes endpoint must itself have matching conversation membership;
assistant turns require a user cause. The checks read bounded parent pages,
without recursively traversing causal history. Conflicts are explicit and do not
repair or recreate edges during a retry. The `aster` property group is initialized
as Atomic in the same organization transaction as the Item and edges.
All graph facts selected by a query participate in validation, including facts
with schema issues. Aster applies no schema-issue exclusion to these queries.

`tests/conversation.rs` includes `support/metadata_graph.rs`: real SQLite and the
production Connect byte endpoints exercise type/relation filtering, unrelated
edges, header-only reads despite an invalid body, missing/duplicate/moved edges,
metadata conflicts, cross-conversation causes, immutable input replay, and Atomic
metadata. Existing conversation tests cover file-backed SQLite reopen and raw
organization/body replication. Documents and publisher tests retain their own
text-body and directory contracts. Focused commands from this repository root:

```sh
cargo test --locked -p aster-core --test conversation --test documents --lib
cargo test --locked -p aster-client --lib
cargo test --locked -p aster-ui --test conversation_views
cargo test --locked -p aster-runtime --test conversation_ui
cargo test --locked -p aster-host --lib
cargo test --locked -p aster-ffi --test documents --test library --test daemon_reader
```

Generated Swift execution uses the [official consumer](../aster-ffi/tests/swift/README.md).
Its one-entry pages validate membership and causes metadata over private Unix
Connect before opening the independent typed body. These contract entry points
do not imply model-provider, PostgreSQL or rendered-device validation.

`publisher::Publisher::queue_observer()` returns a cloneable, local
`PublisherQueueObserver` for its existing 128-slot notify hint queue. Each
successful enqueue and receive updates the counts under the same short mutex
as the queue operation. `resident` and `lifetime_high_water` are actual hint
counts; rejected sends never increase them. `overflowed` counts only Full
rejections, while the original overflow/reconcile behavior is unchanged.
The conservation relation is `enqueued = dequeued + discarded_on_close + resident`.
`dequeued` means handed to the Publisher, not processed, persisted or published.
Close/drop releases queued hints as `discarded_on_close`, then leaves `closed`
and the final counts readable. Notify is dropped outside the accounting lock.

`start_window()` installs at most one `PublisherQueueWindow` across all clones,
returning `None` while a window is installed. Its fixed-size snapshot includes
`start`, `current` and `high_water`; the peak includes the resident count at
installation and excludes earlier preparation peaks. Snapshot reads do not reset
anything. `finish()` returns the final snapshot and releases the slot; dropping
a window releases the slot too. Neither action changes publication, the lifetime
peak or queue admission. Windows remain readable through queue closure, and may
also be installed on the closed, static state. Observers retain only counts and
one optional window, never a channel, watcher, Owner or task. No history, path
labels, logging, RPC or background polling is added. Async receive still waits
on Tokio's original queue waker without holding the mutex across an await.

Direct queue contracts in `src/publisher/watch_tests.rs` cover actual admission,
overflow, both receive paths, cancellation, preparation/window separation,
concurrent production/consumption, and real notify close/drop with surviving
observers. Publisher contracts additionally retain an observer through native
notification/close and verify drop releases queued hints and Owner references.

Conversation organization metadata remains version 1. Conversation bodies use
version 2, independently of Weft's organization and body storage schemas.
Version 1 conversation bodies are rejected with `ConversationError::Schema`.
There is no migration, compatibility reader or implicit upgrade. Existing live
databases and pending commands must remain preserved without automatic replay;
Product validation requires an explicitly fresh database and profile, and readers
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
original outbox rows only afterward. Running-body validation reserves space under
the same limits for one bounded failure receipt, diagnostic and publication
cursor. The cursor is checked against the unsealed Running entries, including
its largest entry index; the final receipt and diagnostic are checked separately.
An oversized candidate still fails before any prefix writes; the saved
content can subsequently be sealed as Failed without deleting acknowledged text.
The body schema and publication command limits remain unchanged.

Metadata and body decoding distinguish invalid persisted data from validation of
new caller input. A stored validation failure is `DataLoss` with the original
domain error retained as its source; preparation cannot turn it into an input
rejection or discard its durable intent.

Direct contracts in `tests/support/receipt_segments.rs` cover the actual
4070-plus-32 boundary, unchanged sealed receipts, full identity/digest replay
after SQLite reopen and raw replication, invalid segments, metadata version 1,
strict rejection of old bodies and atomic whole-body capacity errors. Runtime
contracts use a real stdio peer with 4100 separate deltas before its original
control response, and independently reopen both the stage-before-body and
body-before-outbox-ACK commit windows. The peer is synthetic protocol evidence,
not evidence of a successful model-provider or product run.
