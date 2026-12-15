# Aster product UI

Portable Rust views use the existing document client and execution owner. Apple
can use this crate and `aster-client` without linking `aster-runtime`.

## Product features

`Workspace` owns published project and document selection, opaque link cursors,
local source listings, and one active reader. The driver reopens a disconnected
reader without resending a source mutation. Only a local daemon can use
`SourceDraft` to register and select a source. Repeating a registration requires
explicit input with the same workspace, daemon identity, title and root.

`ConversationWindow` follows the latest four turns or an explicit page. It
retires old readers on navigation and checks a captured window and item before
advancing an entry. `CommandPanel` borrows the library or daemon actions. It
admits one command at a time, validates the current route and complete live
token, and merges an owner receipt only with the matching command and digest.
Closing this panel joins accepted calls. Execution and durable receipts remain
with their original owner.

The `rust-state` features run on the existing actor or a serialized watch
update. Only replaceable reads use a latest-task slot. Tests record synthetic
inputs with `TestStore` and replay the features without executing effects.
`Workspace::metrics` and `ConversationUi::metrics` are disabled initially. The
optional bounded sink retains only typed event categories. Revocation clears
the pending batch. Production code never records private input tapes.

## Views and lifetimes

`ConversationUi::new(Client, workspace)` borrows a platform owner/connection and
owns an independent view client. `conversations(after, limit)` and
`turns(conversation, after, limit)` read small organization projections; turn rows
use one `item_body_states` batch and never read a body. Conversation types and
turn types/contains relations are filtered by SQL before pagination. Follow the
opaque continuation, and restart a live listing when `changes()` reports
a different organization epoch/change head. A list is not a frozen transaction.

`open_turn(item_id, select_body, limit)` opens a shared `TurnReader`. Select only
on a local replica when explicitly desired; remote clients leave selection alone.
One Weft body watch owns its real active-body lease, and all `states()` subscribers
share the latest typed projection. Each subscriber may coalesce intermediate
states. The UI retains one bounded turn projection and one visible entry page,
not historical bodies. Stable Item/entry/block IDs survive page and text updates.
`page(cursor, limit)` requires that cursor's exact body version; stale cursors fail
without changing the current page. The active window stays at its entry offset
across append-only source updates.

For live Next navigation, pass the displayed page's last stable entry ID to
`page_after_entry(entry_id, limit)`. The same bounded request queue resolves its
successor against the reader's current complete projection in one actor step;
it does not require the captured body's version. Repeating an anchor selects the
same successor window, and later deltas/appends retain that window's offset.
`NotFound` (missing anchor) and `OutOfRange` (no successor) leave the page unchanged.
Loading/`Preparing` returns `FailedPrecondition`, unavailable bodies return
`Unavailable`, and closed readers retain the existing closed error. First remains
`page(None, limit)`; explicit cursor requests retain their strict version check.
Apple passes the window identifier and the displayed entry ID to the Rust window.
An entry on a retired window cannot navigate a replacement reader.

`Unavailable(NotLoaded/AwaitingInitialization)` is separate from `Preparing` and
a ready page. Conversation record still validates the complete body: a Weft `Ready`/zero-pending
raw prefix is not necessarily a completed Aster publication. Unsupported schemas
close the reader with a typed error. Read-only observations reconnect with capped
backoff; the body reader stops after six consecutive unsuccessful attempts and
retains its error for `close()`.

Close actions, readers/views and their owning clients before closing a shared
Owner. Reader close/drop releases observation and active priority, keeping local
selection. Closing a view drains its reader window and independent calls/watches;
the borrowed owner and other clients remain usable. Parent client cancellation
ends observations. Explicit close returns cleanup errors; drop initiates cleanup.

## Product commands

Apple uses the [durable command runtime](src/command_runtime/README.md).
Mobile borrows its library runtime; Catalyst uses `DaemonActions` over its
existing private Unix connection. Both expose typed create/send/steer/control,
outbox query/page and complete live observations. Preparation is committed before
creating any User Item, and the same original ID recovers an interrupted prepare.
Unknown attempts are queried, never automatically resent. Closing a view leaves
the owner runtime alive. This crate still has no Swift/platform dependency.

`DaemonActions::receipts` reads the bounded owner page, including commands from
other clients without local outbox entries. `reconcile` explicitly reads back the
original thread. Both share the view's existing bounded Operations and close
drain. Refresh alone does not perform thread reconciliation. Mobile retains its
existing runtime/outbox behavior.

## Explicit execution clients

`ConversationActions` uses a real `ExecutionClient` and an optional Weft relay
client. `create_task`, `send` and `steer` first await the existing conversation or
immutable User Message writes. Send/steer reference the acknowledged Item ID,
exact body version and text digest. `interrupt`, `respond_approval` and
`respond_input` use the complete canonical turn/request identities.

These methods return an immutable `PreparedCommand`, without dispatching it.
`submit()` and `submit_relay()` share the same command ID, target and digest.
Approval decisions and answers require live delivery through `submit()`.
`submit_relay()` rejects them before the relay can persist their payloads.
`prepared(envelope)` also accepts an existing canonical envelope for explicit
retry after a route change. UI preparation and observer state are in memory;
the persistent inbox/outbox and all scheduling belong to execution owner. There is no claim
that a command was queued until a real receipt has arrived. Retrying interrupted
preparation must use the same IDs and inputs; no automatic mutation retry occurs.

`CommandViewState.owner` is the durable execution owner receipt; `relay` is a separate
transport receipt. `WaitingForInput`, `WaitingForProject`, `AwaitingResolution`,
terminal status, generation, source turn and publication-pending facts come from
execution owner. `OutcomeUnknown` never triggers an external RPC retry. `reconcile` is an
explicit user operation on an already owned conversation.

`withdraw_relay()` shows `AwaitingOwner`, even when the relay returned a tombstone.
Only owner withdrawal/receipts can show `Withdrawn` or `TooLate`. Closing a command
observation does not withdraw it or interrupt its Codex turn. Started UI operations
run independently of the observer future; action close stops admission and drains
those calls. It neither owns nor closes the execution owner.

## Bounds and validation

| Resource | Bound |
| --- | --- |
| Metadata/body entry page | 1–64 entries |
| Active turn readers per view | 8; each body remains under document body/conversation record limits |
| In-flight action calls / body page requests | 8 each; excess rejected |
| Prepared-command observations per controller | 64; coalescing state, one watch each |
| FFI action controllers per conversation view | 8 |
| Execution/relay unary transport wait | 30 seconds; timeout preserves uncertainty |
| Execution command / document references | Existing execution owner 256 KiB / 32 |
| Live requests | 128; 4 MiB each, 16 MiB total; Connect response 24 MiB |

`tests/conversation_views.rs` uses real SQLite and manifest/chunk/body replication
for header-only lists, type filtering before pagination, late bodies, ready raw prefixes,
versioned entry pages, Unicode deltas, multiple subscribers and active lease
release. `aster-runtime/tests/conversation_ui.rs` composes the production Connect
service, execution owner owner and original protocol subprocess fixture. It checks duplicate
routes/digests, withdrawal arbitration, typed FFI questions/approval tokens and
old controls, body prefixes across reopen, dropped futures, close and unknown
outcomes without resubmission. The subprocess fixture is not installed-Codex
evidence. Codex adapter/execution owner/Apple document app assertions and timeouts are unchanged.

These new contracts are prepared, not run. After central root/lock wiring, run
sequentially with the shared target, `CARGO_INCREMENTAL=0` and `CARGO_BUILD_JOBS=2`:

```sh
cargo test --locked --offline -p aster-client --test execution_wire
cargo test --locked --offline -p aster-ui --test conversation_views
cargo test --locked --offline -p aster-runtime --test conversation_ui
cargo test --locked --offline -p aster-codex --test protocol_process
cargo test --locked --offline -p aster-runtime --lib --test execution_owner --test codex_events
cargo test --locked --offline -p aster-ffi --test documents --test library
cargo clippy --locked --offline -p aster-codex-protocol -p aster-client -p aster-ui -p aster-codex -p aster-runtime -p aster-ffi --all-targets -- -D warnings
cargo check --locked --offline --workspace --target wasm32-unknown-unknown
cargo check --locked --offline -p aster-ffi --target aarch64-apple-ios-sim
```

Formal Swift generation and the native minimum consumer are documented in
[`aster-ffi/tests/swift/README.md`](../aster-ffi/tests/swift/README.md). Apple conversation UI owns the
actual Apple conversation controls/IME and host execution integration mounts execution on real hosts;
neither is claimed by these module contracts.
