# Aster

AI application for synchronized documents, durable conversations, and managed Codex execution, built on [Weft](https://github.com/EverglowStudio/weft).

This repository provides Rust document sessions in [`aster-core`](crates/aster-core/README.md), a native Codex app-server adapter in [`aster-codex`](crates/aster-codex/README.md), and a durable execution owner in [`aster-runtime`](crates/aster-runtime/README.md). The [Apple app](apps/apple/README.md) consumes standalone typed product FFI bindings for the project/document library, conversation output, execution controls and bounded reader recovery. Phones use the configured LAN/cloud route and persistent command queue; Catalyst also exposes local source control over the private Unix socket. Phones do not expose source paths or document save methods. The adapter manages its own Codex subprocess; it is not a native model runtime or a desktop task takeover interface. Component READMEs describe supported behavior and distinguish protocol tests from real model and device validation.

Catalyst sends commands through the existing private Unix daemon. The daemon
and mobile client reuse the same Rust persistent preparation runtime; Catalyst
opens no replica or separate delivery queue. Closing a view drains its calls
without stopping accepted daemon work. Owner receipts retain controls for
mobile-originated turns, and explicit reconciliation reads the original thread
without automatically resending an unknown outcome.

## Selected text publication

On Unix, `aster_core::publisher::Publisher` publishes explicitly selected Markdown and plain-text sources as independent Weft Document bodies. Replicated `ProjectRef` values contain stable project/node identities and display metadata; the computer's local root stays in node-local storage. Publication persists an intent before the independent body transaction, then replays the same command after an interrupted or uncertain result.

The publisher scans at most 64 sources per batch, tracks bounded filesystem hints and reconciles after overflow or restart. It preserves identity across observed renames, keeps the last good body on missing, binary, unstable, oversized or inaccessible sources, and does not follow symlinks. Deselect and close cancel the previous scan generation and await its work. Selection is explicit; it does not start a daemon, upload arbitrary directories or turn filesystem events into a durable queue.

Projects are Metadata Items with `weft:directory` and `aster:project` types. Published documents use Text content with `aster:document` and `aster:published_document` types. Their `weft:directory_entry` edges use the selected source's filename as the explicit initial name. Item and Edge IDs are canonical UUID strings; the Entry name is independent of the document title and local path metadata.

## Document hosts

The native [`aster-host`](crates/aster-host/README.md) provides an explicitly initialized SQLite daemon and a PostgreSQL server. Its dependencies and entry points are limited to native Unix hosts; unsupported binary targets report an error. The portable crates and workspace WASM check do not imply a browser-hosted daemon. The daemon owns selected-source publication independently of the Apple App, exposes source control only on its private Unix socket, and can serve document replication over authenticated TLS. The server validates its provisioned schema and exposes document/relay protocols without local source control or a Codex runtime.

[`aster-client`](crates/aster-client/README.md) supplies typed read-only catalog access and the separate Unix source-control capability. Relative-link lookup uses bounded pages and opaque cursors; consumers restart after catalog changes. These components alone do not establish a deployed cloud or cross-device route; provision and validate the intended hosts separately.

## Conversation records

`aster_core::conversation::Conversations` stores a conversation as a Metadata Item with type `aster:conversation`, and each role turn as a Structured Item with type `aster:turn`. Conversations have no directory type or body. Small organization metadata supports lists without reading bodies; stable internal entry/block IDs preserve reasoning, tool calls/results and text deltas in independent Map/List/Text bodies. Missing bodies and partially published bodies remain explicit states.

Membership uses `aster:contains` edges from conversation to turn; causality uses `aster:causes` edges from the preceding turn to the new turn. Edges retain the child turn's `User` or `Assistant` display label, but names do not determine identity. The graph is authoritative: every turn read checks that its unique membership and optional unique cause agree with its immutable metadata and execution node. Missing, duplicate, moved or cross-conversation relations fail explicitly. The immutable metadata group is an Atomic property; structured body edits remain independent.

Conversation lists use `QueryItems` with the conversation type, and turn lists use the contains relation and turn type. SQL filters before applying the page limit, so unrelated graph types and relations do not consume pages. There is no old-kind, property-tag or organization-format compatibility path. Swift consumes the validated product DTOs; the Web renderer's `conversation`/`document` discriminants remain display view names.

The native [`aster-runtime`](crates/aster-runtime/README.md) converts actual Codex adapter events into typed source events. Its execution owner persists a bounded command inbox, per-conversation dispatch ownership and each normalized event before publication. Exact replay is idempotent; changed contents conflict. Large events and terminal sealing use bounded resumable commands, retaining the event digest until final publication. Reopening classifies uncertain external outcomes and requires explicit reconciliation without blindly resending commands. Close drains owned work and reaps the adapter. The native host mounts this owner on authenticated transports and publishes owner facts before acknowledging relay delivery; an acknowledgement is not execution success, and external effects are not claimed to be exactly once.

Conversation bodies use format 2, while organization metadata remains version 1. Event identity, sequence and digest proofs are retained in segments of at most 4,096 events; this replaces the former 4,096-event limit for a whole turn. Text, projection, history and transaction budgets remain bounded. Body format 1 is rejected without migration or an automatic retry of its pending commands. Rebuild readers together with the daemon and provision a new library/profile when moving from that format. Streaming entry navigation resolves a stable entry ID in the reader's current projection; the existing opaque cursor API still rejects stale body versions.

## Document sessions

`aster_core::create_document(client, workspace_id, command_id, title).await` explicitly creates a document Item in the fixed `aster` application namespace. It returns `CreatedDocument { key, receipt }`: `key: ItemBodyKey` contains the workspace scope and the canonical Item ID generated by Rust, and `receipt: ItemBatchReceipt` is the original creation receipt. Repeating the same command and title returns the same Item with a duplicate receipt. Creating two documents with the same title creates distinct identities.

Creation commits the organization metadata and an empty, independent body together. It does not open a session or select the body for synchronization. Titles, JSON properties and graph edges belong to the organization; body text belongs to its own Loro document. Metadata contains `body_ref`, which equals the Item ID, rather than embedded body text.

`aster_core::ItemDocumentSession::open(client, workspace_id, item_id).await` observes and edits that existing Item without changing its body's selection. Use this entry point for remote HTTPS or `viaRemote` clients. `open_selected(client, workspace_id, item_id)` first selects the body on the addressed local Owner and then observes it; remote selection is rejected with `PermissionDenied` and the error is propagated. Choose the entry point from the caller's intent. Neither entry point creates a document or maps a freeform name to an ID. There is no namespace override. Pass `client.clone()` when retaining the caller's handle.

- `changes()` yields the latest frame on attachment and suppresses unchanged heartbeats. Aster's document displays and the workspace reader use this stream.
- `states()` also reports liveness heartbeats. It returns owned `ItemDocumentUiState` snapshots with separate metadata, body, `title_save` and `body_save` fields. Readers are independent and may coalesce intermediate updates; the stream does not keep the session alive and preserves native `Send` and local WASM behavior.
- `save_title(command_id, title)` and `save_title_expected(command_id, ItemVersion, title)` return `ItemMutationResult` and use the organization version.
- `save_body(command_id, text)` and `save_body_expected(command_id, ItemVersion, text)` return `ItemBodyMutationResult` and use the body's independent version.
- Each save channel retains its own command, expected version, original receipt and outcome. Identical retries retain their original version; a conflict or unknown outcome on one channel does not replace the other's state. An unknown result requires an explicit retry of the original command.
- `close().await` idempotently cancels and drains this session's work.

An unloaded body is different from an initialized empty body. Only `open_selected` selects it while opening; importing organization metadata does not initialize remote body text. New body edits require `ItemBodyAvailability::Ready` and a live document Item. Deletion hides the Item without discarding body history or receipts; restoring it reuses the same body.

A session owns a client handle but does not own client shutdown. Closing or dropping it leaves the parent client and sibling sessions usable, and keeps the body's persistent local selection. Closing the parent client closes its sessions. Dropping a session triggers shared-kernel cancellation; use explicit `close().await` when cleanup must finish before continuing.

The crate re-exports the shared Item body, metadata, version and receipt types, `ItemDocumentUiState`, `ItemDocumentSaveState`, `ItemDocumentUiOutcome`, `UiError` and `UiPhase`. Business state, conflicts, persistence and cancellation remain in Weft.

## Standalone document SDK examples

Each example creates “Shared field notes” in a private SQLite database.
One reader cancels an extra subscription and keeps its first stream open.
A second session saves a new body. The reader must see the edit without
acquiring the writer's receipt. Each session's active stream ends with
`Closed` followed by EOF. After reopening, the same creation command must
return the same Item and the original receipt's batch ID and sequence.
The new reader must see the saved text.

Install the pinned Rust toolchain, Python 3.11+ and your platform's tools below.
Run one command from the repository root. Add `--offline` for cached Cargo sources.
Keep Cargo output inside the checkout and run one example at a time.

| Example | Command | What to check in the JSON report |
| --- | --- | --- |
| [Web](examples/documents/worker.mjs) | `python3 tools/document-sdk.py web` | Both launches report OPFS files and matching creation receipts |
| [Electron](examples/documents/electron.cjs) | `python3 tools/document-sdk.py electron` | `initial.drained` is 2 and `reopened.drained` is 1 |
| [iOS](examples/documents/Session.swift) | `python3 tools/document-sdk.py ios --device "$ASTER_SIMULATOR"` | The SwiftUI report ends in `PASS` |
| [Android](examples/documents/Session.kt) | `python3 tools/document-sdk.py android --device emulator-5554` | The foreground activity shows the same `PASS` report |
| [HarmonyOS](examples/documents/Session.ets) | `python3 tools/document-sdk.py harmony --device 127.0.0.1:5555` | The focused ArkUI window reports `PASS` |

The launcher enables `aster-ffi`'s `local-documents` feature. Call
`AsterLocalStore.open` with a SQLite URL and workspace ID, then use
`createDocument` and `openDocument`. An `AsterDocumentSession` exposes
`states()`, `saveTitle`, `saveBody` and `close`. Await each session's close
before closing the store. Release each reference after its close completes.
The [Apple app](apps/apple/README.md) uses the default `native-services`
bindings for read-only published documents, authenticated connections and
execution controls.

**Web and Electron** require Node.js 24 and the Bun version in `package.json`.
Run `bun install --frozen-lockfile --filter aster` once.
For Web, put LLVM's `clang` and `llvm-ar` on PATH for SQLite, then run
`bunx playwright install chromium` or set `ASTER_CHROME` to a recent Chrome
executable. For Electron, set `ASTER_ELECTRON` to an Electron executable
(tested with 44.1.1).

Web and Electron run the [same session code](examples/documents/session.mjs).
Web uses a dedicated Wasm Worker and OPFS. Electron uses the generated N-API
preload in an isolated renderer with Node integration off. The launcher checks
the rendered title and body across two launches, then removes the temporary profile.

Each mobile command installs a disposable app on the specified ARM64 simulator
or emulator, reads its report and uninstalls it. The app closes and reopens
the store in one process. The JSON report includes the first frame, save and
external update, cancellation, reopen and drain checks, plus the library and
generator hashes.

**iOS** uses Swift 6 and the generated Swift bindings. On a Mac with Apple
silicon, install Xcode and the Rust target `aarch64-apple-ios-sim`. Set
`ASTER_SIMULATOR` to the UDID of a booted iOS 17+ simulator from
`xcrun simctl list devices booted`. The example displays the result in SwiftUI
and writes it to its own app container.

For Android and HarmonyOS, replace the sample device with its serial from
`adb devices` (Android 15) or local address from `hdc list targets` (HarmonyOS
API 20+). Keep the emulator unlocked and the app in the foreground so the
launcher can verify its on-screen report.

**Android** uses Kotlin and the generated JNA bindings. Install the Rust target
`aarch64-linux-android`, Android SDK 35, build tools 35.0.0, command-line tools
under `cmdline-tools/latest`, platform tools, the NDK, JDK 21 and Kotlin 2.2+.
Set `ANDROID_HOME`, `ANDROID_NDK_HOME`, `JAVA_HOME` and `KOTLIN_HOME`. Put `adb`,
`java`, `keytool`, `kotlinc`, `openssl` and `unzip` on PATH. Point `JNA_AAR` at
JNA's Android AAR and `COROUTINES_JAR` at the kotlinx-coroutines-core-jvm JAR
(tested with JNA 5.18.1 and coroutines 1.10.2).

**HarmonyOS** builds the ArkTS bindings and native HAR with the pinned Weft
generator's `ohos` feature. Install the Rust target `aarch64-unknown-linux-ohos`
and DevEco Studio with HarmonyOS API 20. Set `DEVECO_SDK_HOME`, `OHOS_NDK_HOME`,
`HOS_NDK_HOME`, `JAVA_HOME` and `NODE_HOME` to the SDK, OpenHarmony and HMS
SDK directories, bundled JDK and Node.js respectively. Put `ohpm`, `hvigorw`,
`hdc`, `java` and `node` on PATH. Use an emulator that accepts unsigned debug HAPs.

## Dependencies and validation

The Rust toolchain is pinned in `rust-toolchain.toml`. Weft dependencies and the product UniFFI runtime use the same full Git revision declared in the root `Cargo.toml`; `Cargo.lock` records the resolved graph. Product FFI and Apple hosts live here and do not depend on the demo. Their generation tools resolve the matching generator from the actual fixed Weft source.

The current Weft dependency requires jobs schema 3. Earlier jobs schemas are rejected without migration. Keep earlier libraries and profiles unchanged; provision a fresh library/profile and rebuild the daemon and readers together when adopting this dependency. Native sync validation uses fresh PostgreSQL and SQLite databases, not an upgrade of an earlier running library.

Native integration tests use real SQLite to cover explicit and idempotent creation, observation without selection with editing still enabled, fixed application and workspace isolation with reused titles and command IDs, file-backed recovery, independent title/body versions and outcomes, expected-version conflicts, deletion/restore, independent close, and drop cancellation while an owned native stream survives. Two-replica tests copy one creation and its body initialization before editing the same Item ID on both nodes; organization-only synchronization leaves the body awaiting initialization. Temporary databases use the platform's existing `tempfile` testing pattern and are removed after their owners close.

Organization test replication carries the source's persistent space `epoch` through manifest pages, persists each manifest and transfers its actual fragments in chunks of at most 256 KiB before checking durable receipts. Organization versions are logical writer prefixes; body versions remain independent native version vectors. Existing conversation, document body, replay, cancellation and resource-close assertions remain in place.

The committed lockfile pins the standalone dependency graph. Run:

```sh
cargo test --locked
cargo check --locked --target wasm32-unknown-unknown
python3 tools/node-smoke.py --offline
```

The Node smoke builds the resolved generator and N-API host, checks their Cargo sources, and reopens a temporary SQLite library. The managed package exports business calls from `src/ffi/node/index.js` and session cleanup from `src/ffi/node/platform.js`. Await the Rust close methods before calling `releaseReference`. A closed action still exposes its terminal snapshot, and new calls report `AsterError.Failure` with code `Closed` until the reference is released. The smoke also checks independent stream cancellation and the final snapshot before EOF.

Cargo configuration limits builds to two jobs, disables incremental compilation, and fetches Git dependencies through the Git CLI. Set `CARGO_TARGET_DIR` externally when reusing a build cache. Serialize builds that share it, and keep compilation separate from performance sampling.

Build the native execution daemon with the release profile for product runs:

```sh
cargo build --release --locked -p aster-host --bin aster-daemon
```

The unoptimized development/test profile is a different performance condition. Request and shutdown deadlines remain enforced in both profiles; a release result does not retroactively validate a failed development run. See the [host configuration](crates/aster-host/README.md) for explicit initialization, execution paths and authentication provisioning.

Use the component READMEs for focused test and host setup commands. Keep public documentation and code comments in English, use English Conventional Commits and linear history, and preserve the exact Weft dependency revision. Shared interface or generator changes require rebuilding the affected bindings and checking their actual consumers.

## License

Aster's original source is available under the [MIT License](LICENSE).
The [Codex adapter](crates/aster-codex/README.md) runs a separately installed
Codex executable. External tools and dependencies retain their own licenses.
