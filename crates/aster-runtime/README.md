# Aster Runtime

Native composition crate for the execution owner execution owner. It depends on the shared
`aster-core` domain and the native `aster-codex` adapter. `aster-core` has no
dependency on either native crate and remains usable on WASM.

The `aster_runtime::codex_events` module converts actual adapter
events into typed `aster_core::conversation::SourceEvent` values. It preserves
stable entry/block identities, reasoning part indexes, separate tool call/result
entries, structured tool data, incremental text, and terminal turn facts. It does
not start processes or persist a queue. On Unix, `execution` composes those
responsibilities around this module and the existing Weft storage actor.

## Execution owner API

`ExecutionOwner::open(Arc<Owner>, workspace, aster_codex::Options)` opens the local
execution tables, marks prior in-flight commands `OutcomeUnknown`, and owns one
Codex process. Only roots explicitly registered with `ProjectRepository` are
resolved. `CreateTask` binds an existing Aster Conversation to a newly created
owned thread; arbitrary desktop threads cannot be attached. The host continues
to own the existing document Publisher and shared Weft Owner.

`ExecutionOwner::handle()` returns a clonable `ExecutionHandle`:

- `accept(CommandEnvelope)` and `accept_delivery(RelayDelivery)` return a durable
  **local inbox receipt**, never a transport receipt or an assertion of Codex
  completion. LAN and relay retain the same Weft target, command ID and digest.
  The canonical envelope has empty context and a serialized `CommandPayload`.
  A changed payload with an existing identity conflicts; exact repeats return
  current durable facts without resubmitting an RPC.
- `withdraw(RelayCommand)` serializes with dispatch in the same SQL actor.
  Withdrawal can arrive first and occupy the identity. After dispatch it returns
  `TooLate`; a relay's `withdrawn` flag does not override that local fact.
- `query(id)` / `page(after, limit)` read only bounded command metadata, omitting
  queued payloads and body/outbox contents. `changes()` coalesces revisions and
  terminal worker failures; consumers requery durable facts.
- `requests()` exposes bounded, live typed approval/question content with the
  exact adapter token. Persisted request records contain only tokens and kinds.
- `reconcile(conversation_id)` reads and then resumes the previously owned
  thread through public Codex APIs. Readback is published before resume can emit
  new deltas. Reconciliation of an active generation requires closing/reopening
  that owner first. With no durable turn ID, an ambiguous start stays unknown;
  the owner does not guess the newest external turn.

`Send` references an immutable User Message's Item ID, exact body version and
text digest, plus optional published document IDs. No submitted text is copied
into the command inbox. Missing roots, absent body content and `Preparing`
prefixes wait durably. A changed version/digest fails without an external call.
Ordinary sends are FIFO within a conversation; the scheduler advances its SQL
cursor past blocked conversations. Command receipts retain their thread/turn
ownership after the active session is cleared. First binding checks those
receipts in the binding transaction, so old notifications cannot acquire the
next Send even when a terminal RPC result overtakes the notification queue.
Those notifications are ignored; a conflicting RPC turn still fails explicitly.
`Steer` and `Interrupt` require the current
generation, owned thread and expected turn. Responses additionally require the
complete live request token and matching request kind. Rejected old controls
have durable failed receipts. Approval decisions and user answers are never
retained as runtime queue payloads, and command Debug output omits their content.

Successful steer/interrupt receipts acknowledge their control RPC only. Actual
Send completion/cancellation comes from a terminal source fact. A response write
becomes `AwaitingResolution` until a matching resolution or item/turn completion
arrives. If resolution overtakes the response write future, both facts are required;
resolution alone never turns a failed or ambiguous write into successful delivery.
An external call with no usable result becomes `OutcomeUnknown` and is never
automatically sent again. Restart restores queued references and replays saved
publication intents. Recovery does not read Codex's private database.

`close()` / `wait_closed()` return `Result<ExecutionCloseReport>`. The report
retains the original failure, adapter cleanup/reaping evidence, and recovery
failure separately. Dropping an observer does not cancel an accepted operation
or owned RPC. Dropping the owner initiates cleanup; the host must still await
explicit close before stopping Tokio. Close the execution owner before document
readers/client routes and the borrowed shared Owner. The in-process lease rejects
two execution owners for the same node/workspace.

`aster-host` composes this handle with its document publisher and authenticated
endpoints. Relay delivery is acknowledged only after `accept_delivery` commits;
`TooLate` remains explicit. `aster-client` provides the Connect service interface
that the host registers. This crate contains no UI, FFI binding, renderer,
fork/native-agent support, cloud credentials or independent database.

### Portable clients and explicit service composition

`aster-client::execution::command` now owns the original execution owner command implementation;
`aster_runtime::command` only re-exports it. The portable
`aster-codex-protocol` owns protocol data and the native adapter re-exports those
same types. No second command encoding, digest or execution state machine is
introduced. `ExecutionState` and `PendingRequest` are shared client DTOs.

`ExecutionHandle::target()` returns its durable Aster workspace/node scope.
`ExecutionClient::direct(Arc::new(handle))` calls that real handle.
`execution_service::ExecutionService::new(handle).register(router)` exposes the
same operations through production Connect, validating the supplied scope on
every call. It neither creates nor closes an execution owner. The existing queue,
storage transactions, normalized-event durability, independent body replay and
external OutcomeUnknown behavior are unchanged.

`aster-host` supplies endpoint authentication and lifecycle ownership. Relay delivery
still calls `accept_delivery` before ACK, and owner close precedes the borrowed
platform Owner. Document host/client's document-only daemon/server are not changed by this module.
The new `conversation_ui` integration contracts mount the actual service around
Execution owner/SQLite with the original synthetic subprocess fixture. Their commands, bounds
and pending validation status are in [`aster-ui`](../aster-ui/README.md).

## Persistent tables and budgets

All six `aster_execution_*` tables live in the existing Weft connection and use
SeaORM/SeaQuery. `schema` fixes the new layout; `scope` maintains counters;
`command` owns inbox identities/receipts and retained source ownership, with an
index on scope/thread/turn; `session` owns the thread registry, active turn and
next durable role sequence; `outbox` holds exact typed SourceEvents until body
publication ACK; `request` stores only current token metadata. Absolute root
mapping remains the publisher's local responsibility. The outbox intentionally
contains the normalized content needed for body recovery, not another permanent
transcript/history log; it is deleted after publication. No runtime log records
content, paths, answers, diagnostics or credentials.

| Resource | Bound |
| --- | --- |
| Inbound operations | 64; `try_send` rejects excess without hidden waiters |
| Concurrent active conversations | 8 (ambiguous active slots remain held) |
| Pending adapter RPCs / live requests | 128 each |
| Live request content | 16 MiB total; at most one adapter frame per request |
| Receipt/queue page | 64 entries; receipt queries omit payload columns |
| One canonical command | 256 KiB; bounded serialization |
| Identities per node/workspace | 100,000, including withdrawals |
| Retained queued payloads | 64 MiB; released at dispatch or terminal rejection |
| Publication intents | 128 / 64 MiB; SQL pages contain at most 32 rows within this existing byte ledger |
| One SourceEvent | 8 MiB; consecutive sequence assigned in the intent transaction |
| Private append batch | At most 32 original events / 32 changes and 8 MiB of encoded SourceEvents |
| Document references per Send | 32 |

Existing conversation record body/event limits and Codex adapter 4 MiB frames / 16 MiB queues also apply.
Exceeding a bound fails explicitly. Known content/validation and body-capacity
rejections settle only that turn's publication. The last acknowledged body is
preserved; a bounded failed-body event replaces its rejected outbox suffix in the
same transaction that records `CommandFailure::Publication`. Running bodies
reserve space inside the unchanged tree/text budgets for this failure event and
its publication cursor. Storage, schema, identity, sequence and uncertain write
failures still stop execution and retain the original recovery intent.

The local failed body does not prove that external work stopped. The original
Send stays `OutcomeUnknown` with `Publication` until a matching terminal source
fact or public readback is observed, at which point it becomes `Failed` and
releases its active slot. A single owned interrupt may be sent after persisting
the failure; its RPC result alone cannot settle the Send, and reopen never
retries it. Other conversations and document services remain available. Failure
publication itself must succeed or propagate to supervision; there is no retry
loop or exception swallowing.

## Durable publication contract

1. The execution owner assigns a consecutive sequence for the target role record
   and calls `codex_events::normalize_event` with that record's current projection.
   Adapter delivery sequence is scoped to a process generation and may have gaps
   for unrelated events; it is not the role record's durable sequence.
2. Before publishing, execution owner durably stores the returned **typed `SourceEvent`** and
   its assigned sequence as the publication intent. A `None` result does not
   allocate a body event; requests, retry errors, and lifecycle events still need
   the execution owner's handling.
3. After that durable commit, publish the stored event through
   `Conversations::publish_events`. It drains bounded commands. Each command
   commits its content changes and publication cursor together; only the final
   command writes that event's receipt and advances the record sequence. Each
   Weft body mutation owns its transaction; do not nest it inside the intent
   transaction.
4. After interruption, restart, or an ambiguous publication result, reload and
   replay the same stored `SourceEvent`, including its ID, sequence, and changes.
   **Do not re-normalize the old adapter event against a newer projection.**
   Normalization can depend on already observed blocks; the saved normalized
   event is the replay unit. Exact duplicates remain idempotent, changed contents
conflict, and sequence gaps require the owner to replay missing durable events.

The native worker batches only consecutive notifications that normalize to one
`AppendText` each, for the same owned source and already existing entry/block
identities. It retains the original events separately, including every event ID,
source sequence, digest and receipt. No text deltas are merged into replacement
events. The committed projection can be reused within this batch because those
appends do not create or change entry/block structure. First observations, new
blocks and all other changes use the original ordered publication path.

A batch is staged in one SQL transaction. Each event checks the durable session
sequence, duplicate identity and shared outbox quotas in that transaction; a
failing suffix rolls the whole stage back. Body publication still uses the Core
`publish_events` API and its original 32-step/256-mutation bounds. A separate SQL
transaction ACKs each original outbox row and releases its budget. Recovery only
groups adjacent append rows with the same item, command, source and strictly
consecutive source sequences. Structure and terminal events remain boundaries.
Replaying a committed batch preserves event receipts; lower-level body command
boundaries and their command IDs may differ from singleton publication.

The worker polls the existing cancellation-safe `Events::recv` once at a time;
there is no second raw-event queue. It flushes at the batch count/byte bound, when
no event is immediately ready, and before handling controls, RPC completions,
requests, resolution, structural events or scheduling. During live ingestion,
every bounded batch returns to the owner select loop; startup still settles the
existing bounded outbox before accepting new work. Accepted appends stay owned until staging
succeeds, including when a caller drops its observer. Owned finish stops/reaps
the adapter, flushes those predecessors before control completion and queue
drain, and retains the original typed failure if cleanup also fails. A failed
stage is never reported as a successful publication.

This reduces per-delta storage work; it does not guarantee a control response
through arbitrary stdout backlog. Adapter capacity remains 256 events / 16 MiB,
frames remain 4 MiB, and the original absolute RPC and write deadlines continue
to apply while output is backpressured. A written peer response is not an owner
receipt. A timed-out control remains unknown and is never automatically retried.

Owners that schedule one write per wakeup can call `prepare_events` directly.
`PreparedEvents::has_more` means the same durable batch must be prepared again
against the acknowledged snapshot. Each command contains at most 256 mutations
and processes at most 32 changes or unfinished-entry seals. These are command
bounds, not turn-size limits: the turn still supports 1,024 entries and 128 blocks
per entry. `applied_events` counts only events completed by that command. An
in-flight event is bound to its original ID, sequence and digest; changed payloads
or a different new event conflict. Prior exact duplicates remain harmless.

`TurnContent::Preparing` covers initialization, an incomplete raw publication
prefix, and a partially published event. A `publication_ready` Bool brackets each
command; the body also retains a small typed `pending_event` cursor between
commands. Neither field stores the source payload or an execution queue. Remote
Weft `Ready` with `pending == 0` only means the received CRDT dependencies have
applied, not that the closing Aster marker has arrived. Unknown schema versions,
unknown root fields and invalid completed schemas still fail explicitly. Entry
pages expose no partial terminal projection while publication is preparing.

`source_entry_id` remains stable across adapter process generations. Source event
IDs retain the adapter generation and delivery sequence. Neither identity is an
exactly-once guarantee for external Codex execution.

Tool data remains a Map/List/Text tree. Objects have an explicit `object` wrapper;
non-integer JSON numbers have a `number` Text wrapper so they remain lossless and
distinct from user objects with a field named `number`. No transcript or tool
payload is encoded as a single JSON string in a body Text or Item property.

`turn/plan/updated` arrives through the adapter's `Notification::Other` and becomes
one stable turn-level entry with a `BlockContent::PlanSteps` block. Its explanation,
ordered `PlanStep` values and `Pending` / `InProgress` / `Completed` statuses remain
typed Map/List/Text data. Subsequent updates reconcile that same entry. Streamed
`item/plan/delta` prose still uses `BlockContent::Plan`. Ending or cancelling the
turn seals the entry lifecycle without inventing completed plan steps.

## Integration and validation

The workspace manifests resolve one published Weft revision from the root
Cargo.toml. `aster-runtime` is a workspace member alongside `aster-core`,
`aster-codex` and `aster-ffi`; the root lockfile covers all of them. The native
adapter is the actual `aster-codex` crate, with no machine-specific Cargo patches.

From the integrated Aster repository, run the relevant checks in the centralized
build queue:

```sh
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked -p aster-core --test conversation
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked -p aster-runtime --test codex_events
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo check --locked -p aster-core --target wasm32-unknown-unknown
```

The eleven core contract tests use only `SourceEvent`. The five runtime tests use
the real Codex adapter event types and synthetic SQLite data, retaining normalization,
replay, terminal, reasoning, tool-result, and structured-number assertions. Central validation passed all eleven core contracts, five runtime contracts,
strict Clippy and the core WASM check. That historical evidence covers event
publication; execution-owner tests and host integration have separate contracts
and must be validated for the actual deployed revision.

The selected review fixes add these exact regression tests:

- Core: `bounded_terminal_publication_resumes_exact_event_after_reopen` covers 64
  entries, a 128-block entry, a partial write, duplicate commands, conflicting
  replays, reopening SQLite, unchanged partial text, and fixed terminal receipts.
- Core: `ready_raw_prefixes_remain_preparing_until_the_publication_marker_arrives`
  imports real 3 MiB initialization/update commands one raw piece at a time and
  checks `Ready` / zero pending against Preparing and unsupported schemas.
- Runtime: `actual_turn_plan_updates_preserve_steps_statuses_and_separate_streamed_prose`
  covers real plan notifications, step updates, replay and final typed readback.
- Runtime: `thirty_two_actual_file_changes_cancel_all_sixty_four_entries_with_bounded_replay`
  retains the actual 32-file-change cancellation contract and all 64 entries.

Validation backlog outside the selected fixes: fault-injection coverage between
organization commit and initial body publication, and invalid-cause rejection
coverage. These remain follow-ups, not claims of completed validation.

### Execution owner central validation queue

The 2026-09-20 central run passed six internal, seven execution-owner and five
event contracts, strict all-target Clippy, and the WASM exclusion check. The
root lock update only added this crate's edges to existing dependencies; the
formal Weft revision was unchanged. Reproduce with a shared target, at most
two jobs, and these sequential commands:

```sh
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked -p aster-runtime --lib
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked -p aster-runtime --test execution_owner
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked -p aster-runtime --test codex_events
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo clippy --locked -p aster-runtime --all-targets -- -D warnings
```

Five SQLite contracts cover digest conflicts, withdrawal before submit and its
dispatch race, restart classification, receipt paging/budgets, durable sequence
assignment, partial structured-body publication, and losing the final publication
ACK across two real SQLite reopenings. Retained turn ownership also survives a
cleared session and SQLite reopen, without preventing the original Send from
rebinding a source referenced by its controls. Seven integration contracts and
one deterministic worker unit contract compose the actual subprocess
Codex adapter adapter with Weft storage: dual-route deduplication, terminal-before-response,
per-conversation FIFO, progress on another conversation, steer/interrupt and old
controls, question/approval response resolution (including a partial pipe write), crash/readback without resending,
dropped observers and cleanup, unavailable roots, and body prefixes across reopen.
Organization setup uses the frozen manifest/fragment API, with one-entry pages
carrying the source epoch; importing only the initial body batch still leaves
the Send waiting across reopen until the remaining body arrives.
The Python fixture retains only synthetic identities/counts in its call log. It
does not simulate a real model or claim installed-Codex evidence.

The separate installed-Codex smoke is ignored by default. Only the central agent
may run it after preparing an isolated authenticated `ASTER_CODEX_HOME`; optional
`ASTER_CODEX_BINARY` and `ASTER_CODEX_MODEL` select that installed adapter/model.
It uses a temporary project/database and requests a fixed synthetic reply:

```sh
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked -p aster-runtime --test execution_installed -- --ignored --test-threads=1
```

The one execution owner review is complete. Its two selected P1 fixes passed central
validation, with no second review. Exact regression entry points are:

```sh
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked -p aster-runtime --lib execution::tests::completed_rpc_then_tick_ignores_old_turn_notifications_before_next_send_response -- --exact
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked -p aster-runtime --lib persistence::tests::cleared_turn_ownership_survives_reopen_and_cannot_be_acquired_by_the_next_send -- --exact
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked -p aster-runtime --test execution_owner missing_project_and_body_prefix_survive_reopen_without_dispatch -- --exact
```

The new worker test explicitly consumes completion, scheduler ticks, and queued
old notifications in that order before the next completion. It checks unchanged
second-command facts, two distinct turn/input causes, one actual start per Send,
continued worker operation, duplicate admission, and clean shutdown. It does not
depend on `select!` preferring events or wall-clock sleeps to cause the race.

The installed-Codex contract also passed against CLI 0.142.5 with its returned
supported model `gpt-5.5`, using an isolated authenticated home and a new
synthetic project/task. The assistant reply reached a completed persisted body;
close reaped the process. The recorded session had no tool calls. An earlier
attempt with `gpt-6-astra` returned Failed because the service required a newer
CLI for that model; this environment failure is retained separately. The copied
authentication file was removed after testing. These results do not establish
remote host assembly, Apple conversation controls or cross-device operation.
