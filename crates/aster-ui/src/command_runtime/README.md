# Durable command runtime

`CommandRuntime::open(owner, route, target)` borrows the library's existing
`Arc<Owner>` and `Arc<RouteSession>`. The host must pass the same Owner used to
open the route. The runtime checks the configured application, workspace, and
execution node, explicitly initializes `OutgoingStore`, then strictly opens it.
It creates only a direct local preparation client. It never opens a remote
connection, chooses credentials, starts an execution owner, or publishes facts.

`CommandRuntime::open_direct(owner, execution_backend)` uses the same worker and
store inside the daemon. The backend must target that Owner's node. It creates
no RouteSession, LAN lease, replica, network client, or second execution owner.
Its snapshot carries the fixed `target`, `route: None`, and live connection
generation zero; the execution generation still comes from the actual owner.
Mobile snapshots carry the real `Some(RouteStatus)` and verified route generation.

`ConversationActions::borrow_runtime(runtime)` returns `Arc<RuntimeActions>`.
`DaemonActions::open(DaemonClient)` instead borrows the original verified Unix
connection. It holds only a bounded live snapshot and eight owned RPC calls.
The daemon alone owns preparation, OutgoingStore and recovery. Unix admission
checks Describe and the fixed workspace/node; a lost RPC result is never retried.
Both paths return a committed outbox entry, without a second submit operation.

## Durable operations

All create/send/steer/interrupt/respond-approval/respond-input/withdraw methods
are async and return the committed `OutboxEntry`. `create_task`, `send`, and
`steer` first persist `Preparation`; the serial worker subsequently uses core
Conversations with that original command ID. A returned `Preparing` entry has
no digest and may have no conversation ID. Preparation freezes the original
envelope, body item, version vector, and digest exactly once.

`query(String)` returns one local entry. `page(after, limit)` returns one bounded
local sequence page. Entries for other execution targets are excluded without
rewriting the storage cursor: an empty page can still advance `through` and have
`has_more`. Query and withdrawal reject another target, and withdrawal checks
the immutable target before writing its intent. Command IDs are unique within
the workspace, including across targets.

| Durable evidence | Transport behavior |
| --- | --- |
| Pending, no owner or relay receipt | Query the verified route, then send the original available envelope. |
| Typed InputNotReady, no receipt | Query again, then retry the same envelope. |
| Attempted recovered as Uncertain | Query only; an absent owner or relay result never authorizes replay. |
| Relay receipt only | Observe original owner facts; relay acceptance/ACK is not execution acceptance. |
| Owner receipt | Observe changes; the native owner controls dispatch and recovery. |
| Withdrawal intent | Send only the original identity's withdrawal; preserve the owner's Withdrawn/TooLate decision. |
| NotRetained response without live payload | Query or withdraw only; never reconstruct the answer. |

Ordinary Send may already have an owner `WaitingForInput` receipt. Typed
`InputNotReady` is the existing Steer control preflight response before
acceptance; its original ConnectError reaches OutgoingStore before UI mapping.
Neither condition changes the original identity or permits a different body.

Responses never enter the outgoing SQL payload. Up to eight immediate original
response envelopes may exist in memory, only for an exact current live request
token and route generation. The serial worker prioritizes them over persisted
history, consumes each once, and keeps its permit through transport completion.
Route loss/replacement, observation failure, token retirement, and shutdown
discard queued responses. Reopen therefore reports `PayloadUnavailable` while
retaining the digest for query/withdrawal. A host must not automatically replay
an operation whose answer was lost.

Direct uses `ExecutionClient::direct` with the existing execution handle.
LAN uses only `ExecutionClient::connect(lease.client(), workspace, node)`.
Cloud uses that same lease's relay calls for retained commands and
`ExecutionFactsClient::respond` for original immediate responses. The latter
forwards through the active native publisher only in memory and returns the
real owner receipt; answers and approval decisions never enter a relay payload.
Lost results are reconciled by the original ID, never inferred safe to resend
from an absent query result. Facts observations continue through that client.
The fixed node always denotes the Mac executor, including on the cloud route.
No RelayPuller, independent remote Client, new dial, publisher credential, or ACK
is part of this runtime.

## Observations and close

`snapshot()` and `watch()` return the complete bounded `RuntimeSnapshot`.
`sequence` is a local wakeup counter, not a receipt, relay revision, or page
cursor. Reread query/page for durable entries. `RuntimeLive` contains the actual
ExecutionObservation and verified route generation; snapshot fences stale live
capabilities synchronously, and a separate route observer invalidates retained
watch projections even while command transport is in flight. Remote read
failures revoke live and populate `observation_error`; bounded read retries do
not authorize command replay. `refresh()` wakes reconciliation only.

Cloud facts changes are consumed in order. An older withdrawal is stored with
its own original receipt before the latest receipt is stored with no new
withdrawal. The cursor advances only after both writes. Unknown local command
IDs do not manufacture sending records. The read cursor is deliberately
ephemeral: reopen replays idempotent durable facts from zero, without persisting
another source of truth. Watch messages only wake these authoritative reads.

Actions close/drop affects that view's observers: snapshot becomes closed with
no live capability, and retained watches receive a terminal snapshot then EOF.
Other actions and local queuing remain available. View close is not the library
drain barrier for mutations already started by that view.

The daemon drains CommandRuntime before closing its execution owner, listeners,
and shared Owner. A Unix view close drains its own calls/observation only.
The mobile library must await `CommandRuntime::close()` before closing its other
clients, route, and Owner. The supervisor and joins are started when the runtime
opens; close/drop only stop admission and signal them. Dropping a close observer
does not cancel accepted operations or cleanup, and no new task is spawned from
Drop. The worker completes its current core/storage/transport operation, both
observers exit, started UI operations drain, and the local client closes.

A definite content, validation, permission or capacity rejection during preparation
commits `DeliveryState::Failed` with its original error code, releases the private
payload budget, and leaves later commands runnable. It creates no transport digest
or owner/relay fact. Exact admission, withdrawal and reopen cannot revive it.
Storage, schema, uncertain writes and join failures still stop admission, appear
as typed `failure`, and remain the first error returned by every close observer. A
library must not interpret an error as permission to skip its remaining cleanup.
Core decoding reports validation of persisted metadata/body as `DataLoss` while
retaining the original validation source. Only validation of supplied input is
eligible for the local rejected-preparation terminal state.

The existing eight UI operation, 64 observer, 64 entry page, 256 KiB envelope,
outgoing aggregate, and execution/relay request limits remain in force. The
worker holds only one preparation/envelope and one bounded page at a time.

## Source contracts

The local and network contracts use real SQLite, core Conversations, registered
ExecutionService, authenticated Connect, verified RouteSession, and execution owner
ExecutionOwner. Only the existing Codex subprocess fixture is synthetic. They
cover offline recovery, immutable bodies, typed Steer Wait, unknown delivery,
responses absent from SQLite, preparation/withdrawal ordering, target isolation,
view fences, route retirement, dropped observers, and retained close failures.

The explicit `command-runtime-cloud-contracts` feature adds one ignored contract
against production CloudServer and an independently supplied fresh PostgreSQL
database. Its fixture's native side publishes actual owner receipts and performs
real relay ACKs; mobile mutations use only reader authentication. It covers
original identity on cloud and LAN, old withdrawal plus newer receipt after
reopen, foreign facts, and live publisher retirement. It also sends an immediate
answer through the volatile publisher channel, checks the original owner facts and private SQLite,
and verifies that a lost completion plus an empty original-ID query cannot
authorize replay. The mobile holds no publisher credential; the fixture's native
side completes the real delivery. Host contracts separately inspect PostgreSQL
payloads and the publisher failure matrix. This is not real Codex or real Apple
UI evidence.

Compilation and execution are delegated to the central queue. Module/Cargo
wiring is supplied as a separate patch; this source-only tree does not claim a
build or test pass.
