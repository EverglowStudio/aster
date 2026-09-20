# Aster native document hosts

`aster-daemon` owns one explicitly initialized local SQLite database, a private Unix listener, S07 Publisher and the source-control actor. Optional LAN TLS exposes Weft Item/body replication and the S04 peer identity from the same listener incarnation. On macOS the daemon publishes the actual bound port and `DaemonAddress::bonjour_txt` through system DNS-SD before `open` succeeds. Linux retains its existing listener and TXT behavior without a publisher. This crate does not launch a Bonjour browser or a Codex process.

`aster-server` (feature `postgres`) owns an independently initialized PostgreSQL database. It serves authenticated document/body replication, peer identity and the existing opaque relay. It has no local-file source control, Publisher or execution adapter. A desktop initiates its outbound cloud connection. The daemon reserves its `aster-cloud` pairing before opening the Owner, then starts S04's identity-verified single-peer route with both organization/body sync. It never runs discovery for the cloud endpoint. S04 calls this direct configured route `Lan`; the expected route node here is the cloud replica, while relay commands explicitly target the daemon's independent execution node. Removing cloud configuration also reserves the old pairing so it cannot silently restart fixed-address sync.

`Daemon::pull_relay_page(after)` pulls at most 64 entries/1 MiB through the current verified lease. It has no buffered delivery queue and never ACKs execution. S16 must persist acceptance through S09's ExecutionHandle before acknowledging relay revisions. S10 provides no fake Codex availability or task success. An unconfigured/disconnected relay fails explicitly.

The control actor admits at most 16 waiting operations and drives bounded Publisher batches. Disconnecting a client drops its reply but does not cancel an accepted mutation. A registration first persists an immutable command/payload digest and canonical root in the same Owner database. Its subsequent Item operations commit separately; a retry with the same command resumes the intent and returns the saved project receipt, while a changed payload conflicts. The root remains node-local. The command identity capacity is 100,000. Selections have S07's bound of 256; pages have a 128-row limit. Control Connect messages have a 3 MiB bound, including a worst-case escaped selection page.

Shutdown stops new source admission, withdraws and joins the macOS Bonjour publisher, then cancels and drains listeners, accepted operations and file workers. It closes the route (including borrowed relay calls), then closes Owner and releases the owned socket/locks. Close is cancellation-safe because a supervisor owns cleanup and stores its result. Repeated close returns the same first observed failure. Drop requests shutdown; keep the runtime alive and await close for a completion guarantee. Peer loss is a reconnecting route state; a stopped storage/publisher/route worker is a host failure. P07 owns the subscriber, bounded persistent logging and explicit drain; the binaries observe logging failure, stop business producers, then close the logger. Library users own logging themselves.

## macOS Bonjour lifecycle

The private `bonjour` module calls only `DNSServiceRegister`, `DNSServiceRefSockFD`, `DNSServiceProcessResult`, and `DNSServiceRefDeallocate` from macOS libSystem. Their declarations match the installed Xcode 27 macOS SDK's public `dns_sd.h`: C ABI, opaque pointer reference, `uint32_t` flags/interface, `int32_t` errors, `int` socket, and `uint16_t` port/TXT length. The existing `rustix` dependency enables its `event` feature for `poll`; no new package, helper process or command-line fallback is involved.

Registration uses flags/interface zero, null name/host, `_weft-peer._tcp`, `local.`, the actual listener port in network byte order, and the unchanged TXT from the same `PeerService` mounted on that listener. It does not construct a second service identity or include paths, certificates or credentials in TXT. The LAN certificate must cover the system SRV hostname selected by DNS-SD. Service-name conflict resolution is left to DNS-SD's default automatic renaming.

`Daemon::open` waits for a successful callback with the Add bit set. A synchronous Register return is not publication confirmation. After Register returns, the initial callback has a ten-second deadline. An invalid port, malformed length-prefixed TXT or TXT above 1024 bytes returns `InvalidArgument`; missing Add returns `DeadlineExceeded`; synchronous registration errors, asynchronous errors/Remove, poll/socket/processing failures and owner-thread failure return `Unavailable` with a finite diagnostic. Runtime publication failure stops the host through its existing supervisor; `wait_stopped` and repeated `close` preserve the first failure while still draining every resource.

One OS thread creates, processes and deallocates the registration and its stable boxed callback context. The callback updates only bounded `Cell` state, never reads callback strings, never calls user code, and performs no allocation or fallible operation. No raw pointer crosses threads and there is no manual `Send`/`Sync`. `poll` borrows the DNS-SD fd without owning or reading it; only a readable result permits `ProcessResult`. All poll borrows end before deallocation, which deregisters the service and closes its fd before the callback context is released. These lifetime obligations follow the SDK's Register/ProcessResult/Deallocate contracts.

The second polled socket is a private `UnixStream::pair` stop wakeup. Dropping its sole writer wakes the owner without blocking a Tokio worker. An independently owned task awaits thread exit and joins via `spawn_blocking`; its stored completion is published only after the join. Dropping an open/close observer or the publisher handle does not discard that cleanup. The daemon separates the stop request from listener cancellation so publication withdrawal and join finish before listener cancellation. Cleanup continues after a publication error. As with other host cleanup, the runtime must remain alive; process kill or runtime teardown is not an orderly-close guarantee.

The private fault contracts exercise the actual poll loop, sockets and owner thread with a test-only table for the four C calls. They cover exact parameter bytes/byte order, Add versus Remove/error, failed registration without deallocating an uninitialized reference, invalid/closed socket, processing failure, missing-Add timeout, owner-thread release, repeated close and dropped startup/close observers. Supervisor contracts retain real SQLite, UDS and TLS, gate DNS-SD deallocation, and verify that authenticated Identify still works until withdrawal finishes and that listener/database ownership can then reopen. The macOS daemon integration contract uses the real system registration, checks TXT against authenticated Identify, and reopens the same node with a fresh incarnation. None of these assertions substitutes for observed SRV/TXT discovery or withdrawal on another device.

### S15 central commands

Run from the centrally integrated Aster checkout with the parent's existing target directory. The worker has only formatted and inspected these sources; the following checks are prepared, not reported as passed. macOS daemon tests with LAN enabled require a working mDNSResponder and local-network permission. The separate ignored system contract is selected explicitly:

```sh
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked --offline -p aster-host --lib bonjour -- --test-threads=2
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked --offline -p aster-host --lib bonjour::tests::system_registration_confirms_add_and_close_joins -- --ignored --exact --test-threads=1
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked --offline -p aster-host --test daemon_contracts -- --test-threads=2
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo clippy --locked --offline -p aster-host --all-targets --features postgres -- -D warnings
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo check --locked --offline -p aster-host --target wasm32-unknown-unknown
```

On the parent's prepared Linux build host, check the unchanged cloud/native target with `CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo check --locked --offline -p aster-host --features postgres --all-targets`. Dependency locking or missing target/tool preparation remains central; the worker does not edit root manifests, pins or the lockfile. Existing cloud PG contracts can reuse valid evidence unless the integration changes their inputs.

For actual S15 discovery, run the integrated daemon with the private LAN TLS configuration. Independently browse/resolve `_weft-peer._tcp.local.` on the Apple host and compare SRV port plus raw TXT `app/workspace/node/generation` against that listener's authenticated Identify. Observe withdrawal after awaited close, then restart the same database and observe the unchanged node/new generation. That real network/Apple acceptance remains central work; Add confirmation alone does not establish cross-device reachability or certificate trust.

## Configuration and startup

The binaries accept `--config FILE` and optional `--initialize`. JSON uses `deny_unknown_fields` and a 64 KiB input limit. Initialization creates only the current schema and exits without listening; old layouts are rejected, never migrated. Serving a fresh SQLite file without explicit initialization fails. PostgreSQL serving only validates the schema. Database, socket, trust and log paths are explicit; no default user directories are scanned. The daemon database/socket parents must be owned by the current user with mode `0700`. Locks retain their inodes, a live foreign socket is never removed, and shutdown only unlinks the inode this process bound.

See [daemon.example.json](../../deploy/document-hosts/daemon.example.json) and [server.example.json](../../deploy/document-hosts/server.example.json). The examples contain no live credentials and require deliberate operator configuration. TLS needs a PEM certificate/key and a separate 32–512-character token file. Plain HTTP is accepted only with the explicit loopback access variant and a numeric loopback listener behind authenticated public TLS or an SSH tunnel. No plaintext public listener is allowed. The database URL is read from a separate private file; it is never printed.

Successful startup writes `ASTER_UNIX=...`, optional `ASTER_LAN=https://...`, and `ASTER_NODE=...` for the daemon; the server writes `ASTER_CLOUD=...` and `ASTER_NODE=...`. stdout contains only this startup protocol. Diagnostics use P07's file output; stderr contains finite failure categories. The binaries use two Tokio workers. Logging does not contain credentials, document text, SQL parameters or selected absolute roots. No deployment, IAM, firewall or existing D10 configuration is managed by these entry points.

## Central integration and verification

This S10 worktree intentionally does not edit root composition or `Cargo.lock`. Add `crates/aster-client` and `crates/aster-host` to the central workspace. Add these workspace dependencies, all using the same centrally selected complete Weft Git revision:

```toml
weft-storage = { git = "https://github.com/EverglowStudio/weft", rev = "<central-Weft-revision>" }
weft-host-logging = { git = "https://github.com/EverglowStudio/weft", rev = "<central-Weft-revision>" }
connectrpc = { git = "https://github.com/EverglowStudio/weft", rev = "<central-Weft-revision>", default-features = false, features = ["json"] }
connectrpc-build = { git = "https://github.com/EverglowStudio/weft", rev = "<central-Weft-revision>" }
buffa = { version = "0.9.2", default-features = false, features = ["std", "fast-utf8", "json"] }
```

The revision must include S04 (published at `1b83eac8106bf67640a6b7cd0e6e96aac78bc1d8`) and P07's `weft-host-logging` API. The prepared integration uses `Logging::open`, `install_global`, `observer().wait_stopped`, and `close`. No machine-local path patch or fork checkout is required. S13 consumes `aster-client` only; do not enable `aster-host/postgres` in Apple targets.

After the parent integrates the same revision and lockfile, run these in the central Aster checkout using its centrally assigned shared target directory:

```sh
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked -p aster-client
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked -p aster-host --lib --test daemon_contracts
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo clippy --locked -p aster-client -p aster-host --all-targets --features aster-host/postgres -- -D warnings
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked -p aster-host --features postgres --test cloud_contracts sqlite_to_postgres_over_connect_survives_both_hosts_and_bounds_unacknowledged_relay -- --ignored --exact --test-threads=1
```

The last command requires an explicitly isolated `WEFT_TEST_DATABASE_URL`, one PostgreSQL fixture at a time. It exercises SQLite↔PG over actual authenticated loopback Connect, a ≥1 MiB multibyte body, both host restarts, cloud reads while the Mac is closed, bounded unacknowledged relay pages, and rejection of a changed cloud node. It is not a deployment test. Native contracts additionally cover TLS denial and control-service absence on LAN, IPC registration/deselection, first-publication binary failures, reply/close cancellation, admission overflow and durable registration replay. S13 owns simulator/Catalyst generation and real platform-host checks. No build or test was run in this worker's worktree.
