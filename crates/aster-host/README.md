# Aster native document and execution hosts

`aster-daemon` owns one explicitly initialized local SQLite database, a private Unix listener, selected-source Publisher and the source-control actor. Optional LAN TLS exposes Weft Item/body replication and the identity-verified routing peer identity from the same listener incarnation. On macOS the daemon publishes the actual bound port and `DaemonAddress::bonjour_txt` through system DNS-SD before `open` succeeds. Linux retains its existing listener and TXT behavior without a publisher. This crate does not launch a Bonjour browser. An explicitly configured execution capability additionally owns one execution owner Codex app-server and mounts its existing execution service on Unix and authenticated LAN.

`Daemon::publisher_queue_observer()` synchronously clones the observation handle
from that same Control worker's Publisher. It reports actual resident hints,
lifetime high-water, successful enqueue/dequeue counts, close discards, Full
rejections and queue closure, with one optional observation window. See the
[core contract](../aster-core/README.md) for exact counting/window semantics.
Dequeue is not publication success. Retaining this handle or its window does not
retain the daemon, channel, watcher or Owner; final counts remain readable after
owned shutdown and drop. This adds no RPC, command, worker or separate Publisher.
The cancelled-close daemon contract retains the handle through shutdown and
reopens the same database/socket while the old observation remains readable.

`aster-server` (feature `postgres`) owns an independently initialized PostgreSQL database. It serves authenticated document/body replication, peer identity and the existing opaque relay. It has no local-file source control, Publisher or execution adapter. A desktop initiates its outbound cloud connection. The daemon reserves its `aster-cloud` pairing before opening the Owner, then starts the identity-verified single-peer route with both organization/body sync. It never runs discovery for the cloud endpoint. Identity-verified routing calls this direct configured route `Lan`; the expected route node here is the cloud replica, while relay commands explicitly target the daemon's independent execution node. Removing cloud configuration also reserves the old pairing so it cannot silently restart fixed-address sync.

`Daemon::pull_relay_page(after)` remains a bounded read-only pull through the current verified lease. When both execution and cloud publishing are configured, the separate owned outbound worker performs real owner delivery and publishes durable facts before acknowledging the exact relay revision. An unconfigured/disconnected relay fails explicitly; an ACK never means that execution succeeded.

## Native execution capability

The optional daemon `execution` configuration uses the existing adapter options:

```json
{
  "execution": {
    "executable": "/absolute/path/to/codex",
    "codex_home": "/private/aster/codex-home",
    "cwd": "/private/aster/runtime",
    "config_overrides": [],
    "request_timeout_ms": 60000,
    "shutdown_timeout_ms": 3000
  }
}
```

The executable must be an explicit absolute file; home and cwd must be existing
absolute directories. The operator provisions the independent home and its
authentication. The host does not discover, copy, select or rotate credentials.
The adapter retains its installed-version check, bounded overrides, request
timeout range `(0, 300000]` ms and shutdown range `(0, 30000]` ms. Overrides and
paths are not diagnostics. The timeout fields and overrides have the defaults
shown above. Omitted/null execution serves documents without mounting execution;
an execution Describe then fails, rather than claiming availability.

`--initialize` never starts a version probe or app-server, including when an
execution configuration is present. Serving opens `ExecutionOwner` with the
daemon's existing `Arc<Owner>` and workspace. The adapter's explicit home is used
for a new Aster-owned process; only registered project roots and Aster-created
threads are accepted. Unix and LAN expose the same `ExecutionHandle`, durable
command identity and existing `aster.execution.v1.ExecutionControl` operations.
LAN retains TLS/access authentication and scope checks. SourceControl remains
Unix-only, and both routers keep `allow_proxy: false`. No additional port,
execution protocol, model backend, or Apple dependency is introduced.

Startup has an owned task. Dropping its observer allows bounded startup to
finish, then closes an unclaimed daemon; it does not abandon an initializing
process or release its database lease before cleanup. Failed adapter startup
waits for its existing process cleanup before returning a finite host error.
During serving, an execution owner failure stops the host and survives repeated close.
A rejected thread read or resume affects only its conversation. Explicit recovery
returns `FailedPrecondition` and preserves unknown outcomes. A queued command
requiring recovery fails as `Rejected` before dispatch.
Shutdown stops source admission and starts owned execution cleanup, withdraws
Bonjour, cancels/joins listeners, joins execution cleanup, drains Publisher and
route, and finally closes the shared Owner and releases the socket/database
lease. In particular an Execution Watch cannot indefinitely retain a listener
waiting for an execution owner that has not been told to close. Close reports
check both the execution error and recovery/reaping result; `Ok(report)` alone
is not success. Dropping a close observer leaves this supervisor running.

For remote immutable input, execution owner validates the conversation/user/digest metadata
and selects only that input's exact local body key. The existing selected-body
sync may then fetch it. An absent body or preparation prefix remains
`WaitingForInput`; dispatch still requires the original complete body version
and text digest. This selection uses the existing persistent local selection,
not an invented relay text payload or an empty-body fallback.

`Send` can retain a durable `WaitingForInput` receipt. A `Steer` whose exact
input is not ready instead returns the canonical empty `InputNotReady` typed
FailedPrecondition detail before acceptance. It creates no receipt/revision or
relay ACK; consumers classify it before any error projection that drops details
and retry the original envelope. Invalid input remains a durable rejection and
the original target/generation checks still run first.

The first native batch and the InputNotReady delta retain separate immutable
source manifests. The cloud facts/outbound delta below builds on them. Mobile
outgoing persistence and product route injection are separate consumers. These
source contracts do not establish full product acceptance or real model/device acceptance. The
cloud never opens an execution owner. Dependencies reuse the existing workspace
crates and fixed Weft revision; central integration owns lockfile updates.

## Cloud execution facts and outbound delivery

Cloud publishing requires a separate credential from the existing workspace
reader bearer. The server explicitly pins one execution node:

```json
{
  "execution": {
    "execution_node_id": "the-persisted-daemon-node-id",
    "publisher_token_file": "/private/cloud/execution-publisher-token"
  }
}
```

The daemon's existing `cloud` object adds
`"publisher_token_file": "/private/daemon/execution-publisher-token"`.
It is required only when both daemon execution and cloud are enabled. The two
explicit files contain the same independent 32–512-character secret. They are
read with the existing bounded configuration reader. The secret is never put
in a PairingRecord, facts table, receipt, error or log. The dedicated
`x-aster-execution-publisher` header is marked sensitive; the server compares
`blake3::Hash` values using its constant-time equality. Payload node claims and
proxy headers confer no authority. Existing reader, Owner and relay bearer
authentication are unchanged. A reader may query facts, but may not open a
publisher guard, renew it, publish receipts/observations, or complete a response.

`CloudServer::initialize` explicitly creates facts schema 1 when execution facts
are configured. Its two tables are `aster_execution_facts` (one fixed scope,
incarnation, source cursor, projection head and budgets) and
`aster_execution_fact` (one receipt and optional withdrawal per command).
Existing/partial facts layouts are rejected; initialize is not a repair or an
upgrade operation. Open checks the current layout and configured target without
creating it. Changing the target requires a separately initialized database.
SQLite exercises the same repository in contracts; production cloud uses its
own PostgreSQL pool. No cloud Codex profile or process exists.

Native `receipt_changes` reads current receipt rows in binary
`(revision, command_id)` order. It coalesces intermediate states, includes later
execution transitions and all equal-revision recovery rows, and is independent
of first-acceptance sequence. Its cursor belongs to one target. The serial
worker `observation` includes the open/recover incarnation, current generation,
confirmed revision and live requests including `responding`. Shutdown retains
one terminal observation after real adapter reap, pending completion/publication,
recovery and live-request clearing; it does not query a closed operation queue.
A failed final revision read retains the previous confirmed revision and error.

Cloud `facts_changes(after, limit)` instead uses a cloud projection revision.
`query` returns `OwnerFact { receipt, withdrawal }`; a newer command receipt
does not erase an earlier withdrawal decision. In particular `TooLate` comes
from the owner's actual withdrawal result and cannot be inferred from receipt
revision changes. The source page, delivery results and source cursor commit
together after locking the single metadata row. PostgreSQL ReadCommitted row
locking and the command primary key serialize independent pools; SQLite takes
an Immediate transaction. Older receipts never regress a row, equal-revision
different payloads conflict, and exact committed replay returns the persisted
cursor. Old incarnation/generation/lease publication is rejected inside that
same transaction. Facts retain at most 100,000 command identities and 64 MiB of
accounted receipt/withdrawal metadata. There is no payload or answer history.

`ExecutionFactsClient::connect` borrows a verified `Client` and target; readers
use `query`, `facts_changes`, `snapshot` and `watch`. `FactsSnapshot.live == None`
means there is no current owner capability, not a fabricated closed receipt.
`watch` carries only revision wakeups. Native composition additionally calls
`with_publisher_token`, holds the `publisher` server stream, and calls
`source_cursor(&lease)` every two seconds as a small authenticated renewal.
The guard expires after 30 seconds; an expired guard cannot be revived. No
extra Renew RPC or full-observation heartbeat is required. Guard tokens combine
the cloud PeerService's random process identity with a nonreused local counter.
Replacing an incarnation or server process invalidates old tokens even if the
counter starts over. Disconnect, expiry, replacement and close clear live data;
the periodic guard check also wakes readers without a durable receipt change.

Live observations replace the whole bounded set in memory and are sent only
when the owner revision/lifecycle changes, including its real terminal state.
They retain complete existing request tokens, never approval authority or
answers. Bounds are 128 requests, 4 MiB per request, 16 MiB total request content,
24 MiB for both actual protobuf and protobuf-JSON observation/snapshot encodings,
and a 48 MiB Connect element memory limit. Receipt/fact pages are at most 64
rows and 1 MiB in either encoding. Publishing uses an owned four-entry queue;
disconnected observers cannot abandon accepted transactions. Close drains it
and retains its first storage failure.

Daemon outbound uses only `RouteSession.current().client()`; it neither creates
an independent connection nor owns a RelayPuller. A page is pulled, each actual
`accept_delivery`/withdraw result is committed to cloud, and only then is that
exact relay revision acknowledged. `InputNotReady` leaves the original envelope
unacknowledged and allows later entries/pages to advance; a complete bounded
scan revisits pending entries. Missing input selects the existing body key and
uses normal authenticated body sync. Retry retains original command identity,
digest and target. Lost ACKs/reconnects re-read the persisted source cursor and
owner receipt, without automatically resending external dispatch.

Cloud `RespondInput` and `RespondApproval` use
`ExecutionFactsClient::respond(CommandEnvelope) -> Result<CommandReceipt>`.
Only commands with `retain_payload() == false` are accepted. The reader's
existing authentication, fixed target, complete request token and current
publisher incarnation must all match the live request. These commands never
call `relay_submit` and never enter a durable queue or PostgreSQL payload field.

The publisher stream begins with `PublisherEvent::Lease`, then carries
`PublisherEvent::Response(Box<VolatileResponse>)` once, with the original
`VolatileResponse { delivery_id, envelope }`.
Four shared permits bound queued and outstanding responses, each with at most
256 KiB of canonical command payload. `source_cursor` remains the small renewal.
The native loop checks the exact lease, calls the real owner's `accept`, publishes
normal receipt facts, then calls the publisher-authenticated
`complete_response(&lease, delivery_id, Result<CommandReceipt>)`. Completion
checks that the matching owner receipt is already durable; it does not write a
receipt or advance the source cursor. A newer durable receipt may exist, but the
reader receives the original acceptance receipt. Errors transfer only a fixed
code, never arbitrary diagnostics/details that might contain an answer.

Disconnect, expiration, a replacement lease and close cancel pending responses,
discard undelivered payloads and return real errors to waiting readers. Answers
are never replayed on a new lease. An error can follow owner acceptance or fact
publication: query the original command ID; a missing fact does not authorize
automatic resubmission. Cleanup retains storage errors and the existing owned
close behavior. Normal Cloud answers and failure windows have contract source;
their actual execution remains a central validation responsibility.

Shutdown stops relay admission before native cleanup, waits for reap/recover,
attempts all final receipt pages and the terminal observation while the route
still exists, then releases its guard, closes route and finally Owner. A missing
cloud route or failed final write remains a close error. It does not invent a
remote completion acknowledgement. Dropped startup/close observers leave the
owned supervision running. Full outgoing/mobile/relay product acceptance and
real model/device evidence remain central host execution integration work.

### Cloud execution contracts

Use the existing central target and two-job queue after central source assembly.
Each ignored PG command below needs its own fresh isolated
`WEFT_TEST_DATABASE_URL`; never point it at an existing LAN discovery or deployment database.
The worker has not created a database or run any contract or build.

```sh
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked --offline -p aster-client --test execution_wire --test execution_facts_wire
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked --offline -p aster-runtime --test execution_owner -- --test-threads=2
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked --offline -p aster-host --lib facts::tests:: -- --test-threads=1
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked --offline -p aster-host --features postgres --lib facts::tests::postgres_independent_pools_serialize_replays_conflicts_and_publisher_incarnations -- --ignored --exact --test-threads=1
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked --offline -p aster-host --features postgres --test execution_contracts cloud::lost_ack_replay_wait_body_withdrawal_live_and_owned_close_use_real_cloud_facts -- --ignored --exact --test-threads=1
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked --offline -p aster-host --features postgres --test execution_contracts cloud::responses::volatile_answers_use_real_owner_facts_without_pg_payload_or_relay_even_when_completion_is_lost -- --ignored --exact --test-threads=1
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo clippy --locked --offline -p aster-client -p aster-runtime -p aster-host --all-targets --features aster-host/postgres -- -D warnings
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo check --locked --offline -p aster-client -p aster-runtime -p aster-host --target wasm32-unknown-unknown
```

### Execution host contracts

After integrating these sources and centrally updating the lockfile, use the
existing central target. Do not run another shared-cache build concurrently.
The new contracts use temporary private profiles and ephemeral ports; on macOS
LAN contracts retain the real LAN discovery DNS-SD publisher and need mDNSResponder/local
network access. They run the unchanged execution owner Python protocol fixture under a
small lifecycle observer, never a real model. Process IDs and method identities
are fixture evidence; prompts, answers and credentials are not logged.

```sh
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked --offline -p aster-host --test execution_contracts -- --test-threads=1
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked --offline -p aster-host --lib --test daemon_contracts -- --test-threads=2
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked --offline -p aster-runtime --test execution_owner --test conversation_ui -- --test-threads=2
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo clippy --locked --offline -p aster-host -p aster-runtime --all-targets --features aster-host/postgres -- -D warnings
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo check --locked --offline -p aster-host -p aster-runtime --target wasm32-unknown-unknown
```

The first suite covers Unix/LAN identity and duplicate receipts, typed Watch and
published output, absent execution, invalid configuration/handshake reaping,
dropped startup/close/observation futures, fatal execution/reopen without resend,
and late input fetched over authenticated body sync without manual body import.
The runtime prefix/reopen contract also asserts persistent selection before and
after reopening. No worker build, test, fixture execution, generated bindings,
installation, commit or push is part of this source handoff.

The control actor admits at most 16 waiting operations and drives bounded Publisher batches. Disconnecting a client drops its reply but does not cancel an accepted mutation. A registration first persists an immutable command/payload digest and canonical root in the same Owner database. Its subsequent Item operations commit separately; a retry with the same command resumes the intent and returns the saved project receipt, while a changed payload conflicts. The root remains node-local. The command identity capacity is 100,000. Selections have selected-source publisher's bound of 256; pages have a 128-row limit. Control Connect messages have a 3 MiB bound, including a worst-case escaped selection page.

`WatchSources` starts every subscription with revision 0 and coalesces committed
source, selection and project changes over 100 ms. It consumes the Publisher's
`ProjectRepository::source_changes() -> tokio::sync::watch::Receiver<()>`; this
process-local signal is shared by repository clones, not independent repository
instances or other hosts. The daemon owns one Publisher for its workspace.
The signal is sent inside the existing Owner operation after SQL commit, so a
dropped request observer cannot discard an already committed invalidation.
New reservations, selection ownership, Item mappings, content, paths and source
statuses notify, including first-publication failures with no Document Item.
Scan epochs, fingerprints, dirty flags and pending intents do not themselves
invalidate source pages. Generic successful Owner writes do not advance the
source revision; Owner errors and the Publisher's stored close failure still
terminate the stream with a typed error. Reconnecting gets a fresh initial
notification. The signal is bounded and is not a durable receipt or schema.

The source contracts include a real periodic SQLite scan over two files and a
Unix subscription that must remain quiet while their persisted scan epochs
advance. That contract waits for the production 30-second reconcile interval;
its subsequent content edit must invalidate the same observer. Other contracts
cover no-Item failures/recovery, selection transfer, rename/content replay,
cancellation after SQL commit and owned close. These source changes still need
central execution and Apple pagination/1 MiB acceptance; source inspection alone
does not establish those results.

Shutdown stops new source admission, withdraws and joins the macOS Bonjour publisher, then cancels and drains listeners, accepted operations and file workers. It closes the route (including borrowed relay calls), then closes Owner and releases the owned socket/locks. Close is cancellation-safe because a supervisor owns cleanup and stores its result. Repeated close returns the same first observed failure. Drop requests shutdown; keep the runtime alive and await close for a completion guarantee. Peer loss is a reconnecting route state; a stopped storage/publisher/route worker is a host failure. Host logging owns the subscriber, bounded persistent logging and explicit drain; the binaries observe logging failure, stop business producers, then close the logger. Library users own logging themselves.

## macOS Bonjour lifecycle

The private `bonjour` module calls only `DNSServiceRegister`, `DNSServiceRefSockFD`, `DNSServiceProcessResult`, and `DNSServiceRefDeallocate` from macOS libSystem. Their declarations match the installed Xcode 27 macOS SDK's public `dns_sd.h`: C ABI, opaque pointer reference, `uint32_t` flags/interface, `int32_t` errors, `int` socket, and `uint16_t` port/TXT length. The existing `rustix` dependency enables its `event` feature for `poll`; no new package, helper process or command-line fallback is involved.

Registration uses flags/interface zero, null name/host, `_weft-peer._tcp`, `local.`, the actual listener port in network byte order, and the unchanged TXT from the same `PeerService` mounted on that listener. It does not construct a second service identity or include paths, certificates or credentials in TXT. The LAN certificate must cover the system SRV hostname selected by DNS-SD. Service-name conflict resolution is left to DNS-SD's default automatic renaming.

`Daemon::open` waits for a successful callback with the Add bit set. A synchronous Register return is not publication confirmation. After Register returns, the initial callback has a ten-second deadline. An invalid port, malformed length-prefixed TXT or TXT above 1024 bytes returns `InvalidArgument`; missing Add returns `DeadlineExceeded`; synchronous registration errors, asynchronous errors/Remove, poll/socket/processing failures and owner-thread failure return `Unavailable` with a finite diagnostic. Runtime publication failure stops the host through its existing supervisor; `wait_stopped` and repeated `close` preserve the first failure while still draining every resource.

One OS thread creates, processes and deallocates the registration and its stable boxed callback context. The callback updates only bounded `Cell` state, never reads callback strings, never calls user code, and performs no allocation or fallible operation. No raw pointer crosses threads and there is no manual `Send`/`Sync`. `poll` borrows the DNS-SD fd without owning or reading it; only a readable result permits `ProcessResult`. All poll borrows end before deallocation, which deregisters the service and closes its fd before the callback context is released. These lifetime obligations follow the SDK's Register/ProcessResult/Deallocate contracts.

The second polled socket is a private `UnixStream::pair` stop wakeup. Dropping its sole writer wakes the owner without blocking a Tokio worker. An independently owned task awaits thread exit and joins via `spawn_blocking`; its stored completion is published only after the join. Dropping an open/close observer or the publisher handle does not discard that cleanup. The daemon separates the stop request from listener cancellation so publication withdrawal and join finish before listener cancellation. Cleanup continues after a publication error. As with other host cleanup, the runtime must remain alive; process kill or runtime teardown is not an orderly-close guarantee.

The private fault contracts exercise the actual poll loop, sockets and owner thread with a test-only table for the four C calls. They cover exact parameter bytes/byte order, Add versus Remove/error, failed registration without deallocating an uninitialized reference, invalid/closed socket, processing failure, missing-Add timeout, owner-thread release, repeated close and dropped startup/close observers. Supervisor contracts retain real SQLite, UDS and TLS, gate DNS-SD deallocation, and verify that authenticated Identify still works until withdrawal finishes and that listener/database ownership can then reopen. The macOS daemon integration contract uses the real system registration, checks TXT against authenticated Identify, and reopens the same node with a fresh incarnation. None of these assertions substitutes for observed SRV/TXT discovery or withdrawal on another device.

### LAN discovery contracts

Run from the centrally integrated Aster checkout with the parent's existing target directory. The worker has only formatted and inspected these sources; the following checks are prepared, not reported as passed. macOS daemon tests with LAN enabled require a working mDNSResponder and local-network permission. The separate ignored system contract is selected explicitly:

```sh
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked --offline -p aster-host --lib bonjour -- --test-threads=2
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked --offline -p aster-host --lib bonjour::tests::system_registration_confirms_add_and_close_joins -- --ignored --exact --test-threads=1
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked --offline -p aster-host --test daemon_contracts -- --test-threads=2
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo clippy --locked --offline -p aster-host --all-targets --features postgres -- -D warnings
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo check --locked --offline -p aster-host --target wasm32-unknown-unknown
```

On the parent's prepared Linux build host, check the unchanged cloud/native target with `CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo check --locked --offline -p aster-host --features postgres --all-targets`. Dependency locking or missing target/tool preparation remains central; the worker does not edit root manifests, pins or the lockfile. Existing cloud PG contracts can reuse valid evidence unless the integration changes their inputs.

For actual LAN discovery, run the integrated daemon with the private LAN TLS configuration. Independently browse/resolve `_weft-peer._tcp.local.` on the Apple host and compare SRV port plus raw TXT `app/workspace/node/generation` against that listener's authenticated Identify. Observe withdrawal after awaited close, then restart the same database and observe the unchanged node/new generation. That real network/Apple acceptance remains central work; Add confirmation alone does not establish cross-device reachability or certificate trust.

## Configuration and startup

The binaries accept `--config FILE` and optional `--initialize`. JSON uses `deny_unknown_fields` and a 64 KiB input limit. Initialization creates only the current schema and exits without listening; old layouts are rejected, never migrated. Serving a fresh SQLite file without explicit initialization fails. PostgreSQL serving only validates the schema. Database, socket, trust and log paths are explicit; no default user directories are scanned. The daemon database/socket parents must be owned by the current user with mode `0700`. Locks retain their inodes, a live foreign socket is never removed, and shutdown only unlinks the inode this process bound.

See [daemon.example.json](../../deploy/document-hosts/daemon.example.json) and [server.example.json](../../deploy/document-hosts/server.example.json). The examples contain no live credentials and require deliberate operator configuration. TLS needs a PEM certificate/key and a separate 32–512-character token file. Plain HTTP is accepted only with the explicit loopback access variant and a numeric loopback listener behind authenticated public TLS or an SSH tunnel. No plaintext public listener is allowed. The database URL is read from a separate private file; it is never printed.

Successful startup writes `ASTER_UNIX=...`, optional `ASTER_LAN=https://...`, and `ASTER_NODE=...` for the daemon; the server writes `ASTER_CLOUD=...` and `ASTER_NODE=...`. stdout contains only this startup protocol. Diagnostics use host logging's file output; stderr contains finite failure categories. The binaries use two Tokio workers. Logging does not contain credentials, document text, SQL parameters or selected absolute roots. No deployment, IAM, firewall or existing deployment configuration is managed by these entry points.

## Dependencies and verification

`aster-client` and `aster-host` are members of the root Cargo workspace. The root
`Cargo.toml` and `Cargo.lock` select the same full Weft revision for storage,
logging, Connect and code generation. No neighboring checkout or machine-local
Cargo patch is required. The host uses `Logging::open`, `install_global`,
`observer().wait_stopped`, and `close`. Apple clients do not enable
`aster-host/postgres` or depend on the native execution owner.

Run the relevant checks from the Aster root, serializing builds that share a
cache:

```sh
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked -p aster-client
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked -p aster-host --lib --test daemon_contracts
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo clippy --locked -p aster-client -p aster-host --all-targets --features aster-host/postgres -- -D warnings
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked -p aster-host --features postgres --test cloud_contracts sqlite_to_postgres_over_connect_survives_both_hosts_and_bounds_unacknowledged_relay -- --ignored --exact --test-threads=1
```

The last command requires an explicitly isolated `WEFT_TEST_DATABASE_URL`, one PostgreSQL fixture at a time. It exercises SQLite↔PG over actual authenticated loopback Connect, a ≥1 MiB multibyte body, both host restarts, cloud reads while the Mac is closed, bounded unacknowledged relay pages, and rejection of a changed cloud node. It is not a deployment test. Native contracts additionally cover TLS denial and control-service absence on LAN, IPC registration/deselection, first-publication binary failures, reply/close cancellation, admission overflow and durable registration replay. Apple document app owns simulator/Catalyst generation and real platform-host checks. No build or test was run in this worker's worktree.

## Private durable preparation

An execution-enabled daemon opens one `aster-ui::CommandRuntime` with its own
Owner and direct ExecutionHandle. Its Unix-only `DurableCommands` service commits
the existing outgoing preparation before core creates a User Item. Restart uses
the original ID to recover a missing finish without creating another message.
Attempted/Unknown rows remain query-only even when no execution receipt exists.
No LAN service, RouteSession, replica, alternate queue, or forwarding capability
is introduced. The existing 0700 parent / 0600 socket ownership checks remain.
Daemon close drains this runtime while execution is alive, then closes execution,
listeners and the shared Owner. Closing a client or view does not stop the daemon.

The synthetic `conversation_binding_fixture` example starts this real daemon
and private API for the generated Swift smoke/XCTest consumers. Only its Codex
subprocess is a protocol fixture. Focused native contracts are:

```sh
cargo test --locked -p aster-host --test execution_contracts durable_commands::unix_durable_
cargo test --locked -p aster-ffi --test mobile_execution daemon_commands::
cargo build --locked -p aster-host --example conversation_binding_fixture
```

The recovery contract runs an isolated child that exits after acknowledged intent
and User Item writes, without Owner cleanup, then reopens the same daemon database.
Its explicitly invoked ignored child is a crash helper, not a separate passing test.
