# Aster Apple app

The Tuist app provides project/document navigation, conversation output and
execution controls through generated `AsterFfiApple` bindings. The iPhone owns a
private Rust SQLite replica and a persistent command runtime over configured
LAN/cloud routes. Catalyst reads the daemon through Rust Connect Unix IPC and
also exposes local source controls. Documents remain read only on both reading
surfaces. The local content renderer supplies Markdown, plain text, selection
and code-copy display in WKWebView; TypeScript owns no business state.

The [conversation consumer contract](Contracts/README.md) describes command,
reader and native-input behavior. Source tests, generated bindings, installed
model behavior and device execution are separate validation scopes.

## Native toolbar controls

Catalyst toolbar actions use `ToolbarActionButton`, whose `UIViewRepresentable` creates one ordinary UIKit container and one `UIButton`. The container owns the button's constraints and target/action for its lifetime. Updates change the existing button's configuration, enabled state, accessibility properties and current callback; dismantling disables it, removes the target and releases the callback. The toolbar content has no SwiftUI `Button` for Catalyst to extract into a native toolbar item. This boundary targets the observed startup exception where the native Refresh button was detached while its toolbar wrapper retained a constraint to it and contained only an image view. A SwiftUI `HStack` did not prevent that extraction.

iOS continues to use a SwiftUI `Button`. Both platforms keep the original disabled predicates, actions, navigation and normal library-open/refresh sequence. This does not introduce an `NSToolbar` or scene owner, timers, or business state. Validation requires a newly built and signed Catalyst binary: exercise initial connection, Refresh across busy/ready transitions, Sources/Refresh/Done and the system picker, document navigation/Reload, sidebar resizing, foreground and Close/Open. Static checks do not establish that the startup exception is fixed.

## Rust boundary and lifecycle

`AsterLibrary.openMobile` opens the configured SQLite Owner with identity-verified routing route pairings reserved **before** restoring synchronization. It validates and saves operator-supplied pairings, then starts `RouteSession::open_with_item_sync`. The fixed Aster namespace, workspace, TLS/token, expected execution/cloud node and service generation retain their Weft checks. Verified LAN origins are atomically retained in the adjacent private `connection.routes.json`; discovering a service does not create trust. The shared Weft Apple package forwards bounded Bonjour/path facts to Rust synchronously. Overflow stops the browser and is visible in the UI.

`AsterDaemonControl.connect` requires a successful local daemon Describe handshake. It exposes `library()` separately from source registration/select/deselect. Catalog queries and stream reconnections recheck the same workspace and original daemon node. Root paths occur only in local source control requests and node-local publisher storage. The phone's library/reader objects have no create, save or path-writing operations. The old document persistence store/session methods remain Rust-only persistence-contract test helpers and are no longer exported to Swift.

Projects and documents occupy one visible page of at most 64 entries. Next replaces the page; an empty filtered page can still have a next cursor. Real organization changes reset live cursors. Two-second health heartbeats do not trigger page reloads. Source invalidations have their own daemon stream, so a failed first publication without a Document Item remains visible in Sources. Invalidation revisions are subscription-local wakeups, not publication receipts.

Relative links use `resolveDocumentLink(itemId:relativeHref:after:limit:)`, returning `DocumentLinkPage { identities, nextCursor }`. The FFI maps one document host/client page and does not scan the graph. Native navigation awaits pages of 64 in one cancelable task and retains only the current opaque cursor. An empty page with a cursor continues; an empty terminal page means no match. A match contains one identity and no cursor. Item storage organization epoch/change changes invalidate the lookup: the FFI preserves document host/client `Aborted` as `CatalogChanged`, and Swift restarts from the first page even if the watch has not arrived. Watch invalidation also discards pending page/source results and restarts. Cursors are never parsed or logged in Swift. Changing selection or closing cancels the task; additional link clicks while it is busy do not stack more tasks. There is no total-project/item scan quota or arbitrary total-page cap.

`AsterDocumentReader.states()` combines typed document and connection facts in Rust. A ready empty body differs from a missing body. Cached content, downloading, readable, unavailable and errors remain distinct. Connection success does not claim synchronization is current. Source errors/missing/deselected statuses preserve the last published text without calling a nonexistent body empty.

Rust retries read-only subscriptions after a bounded one-second delay, one attempt per subscription. IPC reconnect first revalidates Describe and then waits for real state. Source commands are never automatically retried. An uncertain write reports `OutcomeUnknown` and asks the user to query Sources; an identical registration retry in the current app process retains the single input draft's original command ID. Select/deselect require a new explicit user action. Native foreground transitions coalesce into a serialized lifecycle; `.inactive` keeps the runtime, `.background` closes subscriptions/readers/routes/Owner and `.active` reopens the same private replica. Unix close only confirms local cancellation/draining; it cannot acknowledge daemon shutdown. Closing Catalyst never shuts down the daemon. No mobile background execution is claimed.

The native reader lifecycle holds one close/open task and one coalesced pending intent. A failed first open retries the still-selected document after one second even when no document state exists. Both a restored connection and a later exhausted reader can request recovery; their event order does not determine whether recovery happens. Reload reader rebuilds the Rust reader as well as the WebView. Error text survives retry attempts until a real healthy reader state arrives; cleanup errors remain visible separately. Closing cancels and awaits this lifecycle before closing readers/library, and retired reader events are fenced by a reader generation. Existing Connect and watch timeouts are unchanged.

## Conversation commands

Catalyst and iOS use the same async typed `durableCommands()` actions. Catalyst
borrows its original Unix daemon connection; the daemon owns CommandRuntime and
OutgoingStore. It commits preparation before the User Item write, then recovers
with that original ID after interruption. Catalyst opens no replica or route.
Swift holds drafts and an unconfirmed ID only; query/refresh never resends an
Unknown result. Approval/input answers remain in the existing bounded Rust live
window. Closing the view drains its calls without stopping daemon work.
Catalyst also reads a separate bounded owner receipt page so mobile-originated
turns retain full generation/thread/turn controls. Its explicit Reconcile action
reads the owner's original thread; ordinary Refresh never triggers that readback.
Neither operation creates an outbox entry for a remote command or retries Unknown.
See [conversation contracts](Contracts/README.md) for the real daemon fixture,
generated Swift consumers and focused verification.

## Source selection and system access

Catalyst exposes separate **Choose a file…** and **Choose a folder…** actions. A single sheet presents `SourcePicker`, a `UIViewControllerRepresentable` that creates a new `UIDocumentPickerViewController(forOpeningContentTypes:asCopy:)` for that selection. File selection allows text types; directory selection allows only `.folder`, following [Apple's UIKit directory-selection example](https://developer.apple.com/documentation/uikit/providing-access-to-directories). Both explicitly use `asCopy: false` to open the original source and disable multiple selection. The source view no longer uses SwiftUI `fileImporter`: both its mixed-type configuration and the separate directory-only configuration left Open disabled on a directory in the actual Catalyst panel. The public API does not establish whether the sibling modifiers shared their presentation or content types, so that remains unconfirmed.

The picker delegate delivers at most one selection or cancellation and releases its callback. Updates keep the current callback without replacing the controller or changing its content types; dismantling removes the delegate and callback, and ignores late events. Both actions send the selected URL through the same source-control path; canceling either picker does not publish a source. For runtime diagnosis, the public `initForOpeningContentTypes:asCopy:` arguments must show `public.folder` and `false` for the folder action (`documentPickerMode` is open), and text types with `false` for the file action. Record the actual system panel's allowed types and directory-selection flag if selection is still disabled; a successful build or the initializer alone does not prove that a directory can be selected.

The app holds the selected security-scoped URL only while sending a source selection. For a directory, it registers that directory as the project root and selects the empty relative path; for a file, it registers its parent and selects just the filename. Registration alone does not select the rest of the parent directory.

The daemon independently validates actual filesystem access and persists the selection. A picker grant is not passed across processes, and this app does not claim a bookmark grants daemon sandbox permissions. The development daemon runs with its configured user's actual access. Restart the **daemon**, then edit the same source while Catalyst is closed to verify persisted access and continued publication. Access denial is an error to correct at the daemon/source; the app does not silently copy files to a different path. Stop publishing retains originals and previously published history.

## Private device configuration

Launch arguments are `-aster-profile` (1–64 ASCII letters/digits/dashes/underscores), `-aster-workspace` (default `aster-local`), and optional `-aster-connection` (private configuration file). They do not contain tokens. The default profile directory is `Application Support/Aster/S13/<profile>/` inside the app data container. It contains `aster.sqlite` and `connection.json`. A missing/invalid configuration is an explicit connection error, with no synthetic document fallback.

Mobile `connection.json` has this schema; substitute deployment material in an ignored/private file, never in source:

```json
{
  "workspace_id": "aster-local",
  "lan": {
    "node_id": "ACTUAL_EXECUTION_NODE_ID",
    "origin": "https://CONFIGURED_LAN_HOST:PORT",
    "trusted_cert_pem": "ACTUAL_PEM_OR_EMPTY_FOR_PUBLIC_CA",
    "bearer_token": "ACTUAL_PRIVATE_TOKEN",
    "ssh_loopback": false
  },
  "cloud": {
    "node_id": "ACTUAL_CLOUD_NODE_ID",
    "origin": "https://CONFIGURED_CLOUD_HOST",
    "trusted_cert_pem": "",
    "bearer_token": "ACTUAL_PRIVATE_TOKEN",
    "ssh_loopback": false
  }
}
```

`cloud` can be null for the isolated LAN scenario. Explicit `ssh_loopback: true` is limited to Weft's numeric, authenticated HTTP loopback configuration; Bonjour does not retarget it or weaken HTTPS. A local loopback fixture is not LAN/TLS acceptance. Workspace and stable node IDs must come from the real document host/client instances.

The profile records its workspace/LAN/cloud identities before writing pairings. Changing those identities or adding/removing the cloud route requires a fresh profile; it is explicitly rejected for an existing profile. This prevents an old cloud pairing from accidentally restarting as an unverified fixed-address synchronization path. Credentials and configured origins can be updated for the same identities when reopening.

Catalyst accepts `-aster-socket <private daemon socket>` or reads `{"socket_path":"<private daemon socket>"}` from its private connection file. The document host/client socket's parent must be owned by the same user with mode 0700 and the socket with mode 0600. No root paths, tokens or configuration contents are included in the UI diagnostics or build reports.

## WKWebView contract

The app packages only `index.html`, `renderer.js` and `renderer.css` from the content renderer **host** build. File read access is restricted to that directory. The page is nonpersistent, has no business network connection and cannot navigate to another page or open a new WebView.

The native sender calls constant `window.AsterRenderer.receive(frame)` with a structured argument. It retains one current window and one encoded in-flight transfer, bounded to 8 MiB each; slices are at most 256 KiB of valid UTF-8, with at most one unacknowledged frame. Session/generation/sequence and ACK phase/index fence stale callbacks. Updates while waiting coalesce into the latest snapshot; unchanged Rust versions do not resend the body on health heartbeats. An ACK timeout retries the same frame once, then permits one new-generation recovery; continued failure asks the user to reload. No unbounded retry queue is retained.

Only a main-frame message from the expected file URL and current WKWebView/session is honored. Copy and link actions must match the committed identity and position. Native code handles clipboard/external links; relative document links go through Rust's already-published, same-project resolution. It never selects additional files because of a link. Renderer oversize is explicit; no stored text is truncated. A WebKit process termination or Reload reader creates/rebinds the display and resends the current Rust snapshot. ACK establishes React commit, not painted-frame timing.

## Central validation commands

The Apple artifact command builds Rust libraries in release mode, matching the
Xcode Release app. The generator executable's own debug profile does not select
the generated libraries' profile; the artifact invocation explicitly passes
`--release`. XCTest's Debug app configuration uses this same generated package.

The committed manifests and lockfile select one Weft revision for the platform, Connect and UniFFI. The Apple graph consumes portable `aster-client` and `aster-ui`; it does not depend on `aster-host`, PostgreSQL or the native Codex adapter. Binding generation resolves its tools from that same fixed source.

Run from the Aster root. Serialize builds that share `CARGO_TARGET_DIR`; all build orchestration enforces two jobs and incremental off. Existing Bun 1.4.0 dependencies must already be installed; the renderer command does not install them.

```sh
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked -p aster-ffi
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo clippy --locked -p aster-ffi --all-targets -- -D warnings
python3 tools/apple.py --offline sources
python3 tools/apple.py --offline renderer
python3 tools/apple.py --offline bindings
python3 tools/apple.py --offline build --platform simulator
python3 tools/apple.py --offline build --platform catalyst
```

`sources` resolves the real Weft generator and WeftPeerDiscovery package, not a neighboring checkout. Rust input hashes include the FFI's actual local dependency graph, including `aster-client`. Bundling validates renderer source/lock hashes and each copied asset. Swift package/plist/Mach-O checks still reject non-simulator and non-macabi slices. Every build result says `runtime: not run`; current source/pins require new evidence instead of reusing document persistence's old binary.

After choosing an installed iPhone simulator, native transport tests are:

```sh
xcodebuild -workspace apps/apple/Aster.xcworkspace -scheme Aster \
  -configuration Debug -destination "platform=iOS Simulator,id=$ASTER_SIMULATOR" \
  -derivedDataPath apps/apple/.build/DerivedData-simulator -jobs 2 \
  -only-testing:AsterTests/RendererTransferTests \
  -only-testing:AsterTests/DocumentReaderLifecycleTests \
  -only-testing:AsterTests/DocumentLinkLookupTests CODE_SIGNING_ALLOWED=NO test
```

The three XCTest cases cover complete large Unicode/script-text round trips, stale/wrong ACK fencing and encoded JSON budget overhead. Three new Rust library tests use actual Publisher/SQLite/route/typed streams for a >1 MiB cached body, independent subscribers, links, drop/close/reopen, organization arriving before its body, and rejecting a changed route identity before opening the Owner. The organization-only case deliberately transfers only organization updates and is not an end-to-end synchronization claim. Existing document persistence Rust contracts remain in the same FFI test command.

Five additional `DocumentReaderLifecycleTests` cover first-open failure with no document state, both orders of connection restoration versus reader exhaustion, 100 busy Reload/recovery requests coalescing to one next attempt, and cancellation during backoff. The tests control operation suspension and count concurrent operations; the maximum is one. They exercise the production lifecycle coordinator, not a fake library in the product. Their controlled operations establish scheduling only; actual new body arrival still requires the real daemon scenario below. These tests have not been run by the implementation worker.

Six `DocumentLinkLookupTests` cover empty continuations and a late match, terminal absence, watch invalidation during both page and source reads, `CatalogChanged` before any watch, cancellation, and preserving page errors. They establish native cursor consumption only. The FFI publication test now consumes real link pages of one, asserts a filtered empty page retains its cursor, validates the page limit, and checks that a real project rename makes the prior cursor return `CatalogChanged`. It keeps the original link/content/close assertions. Document host/client owns the real parent/child traversal and per-call query-count contracts; these Swift cases do not substitute for them.

For link pagination validation, run the FFI publication contract and regenerate the bindings before running the native lookup cases:

```sh
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked -p aster-ffi --test library mobile_reads_real_publications_offline_and_reopens_without_writes
python3 tools/apple.py --offline bindings
python3 tools/apple.py --offline build --platform simulator
xcodebuild -workspace apps/apple/Aster.xcworkspace -scheme Aster \
  -configuration Debug -destination "platform=iOS Simulator,id=$ASTER_SIMULATOR" \
  -derivedDataPath apps/apple/.build/DerivedData-simulator -jobs 2 \
  -only-testing:AsterTests/DocumentLinkLookupTests CODE_SIGNING_ALLOWED=NO test
```

In the real source fixture, follow a relative link whose target lies beyond the first 64 children and verify the target's published text. Repeat with organization changes while lookup is in progress, then with selection/close canceling lookup; old results must not navigate. Document host/client's deterministic graph tests establish late parent/child edge ordering, and the native cases establish both watch/error restart paths. Keep these evidence scopes separate and preserve all existing timeouts.

For the selected failed-first-open recovery repair only, the coordinator can run the focused contract after integrating the current Apple bindings:

```sh
xcodebuild -workspace apps/apple/Aster.xcworkspace -scheme Aster \
  -configuration Debug -destination "platform=iOS Simulator,id=$ASTER_SIMULATOR" \
  -derivedDataPath apps/apple/.build/DerivedData-simulator -jobs 2 \
  -only-testing:AsterTests/DocumentReaderLifecycleTests CODE_SIGNING_ALLOWED=NO test
```

## Actual simulator and Catalyst operation

Start the real document host/client daemon/server and publish synthetic files through its real local control path. Their configuration examples and permissions are in [`deploy/document-hosts`](../../deploy/document-hosts). After preparing an isolated private daemon configuration and synthetic selected source:

```sh
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo build --locked -p aster-host --bin aster-daemon --example publish_source
"${CARGO_TARGET_DIR:?}/debug/aster-daemon" --config "$ASTER_DAEMON_CONFIG" --initialize
"${CARGO_TARGET_DIR:?}/debug/aster-daemon" --config "$ASTER_DAEMON_CONFIG"
```

Keep the last command running in a separate coordinator-owned terminal. It reports `ASTER_NODE`, `ASTER_UNIX` and optional `ASTER_LAN`; use those actual identities/endpoints. In another terminal, the real control client registers and publishes only the named synthetic file:

```sh
"${CARGO_TARGET_DIR:?}/debug/examples/publish_source" "$ASTER_SOCKET" "$ASTER_WORKSPACE" \
  "$ASTER_PUBLICATION_COMMAND" "$ASTER_SOURCE_ROOT" "$ASTER_RELATIVE_FILE" "Published documents"
```

It waits for actual publication and reports `ASTER_PROJECT_ID`, `ASTER_PROJECT_ITEM_ID`, `ASTER_DOCUMENT_ID` and `ASTER_SOURCE_ID`. It does not inject bodies into a phone database. Preserve the command ID for an explicit identical registration retry. Directory selection/system-picker access still requires the actual Catalyst scenario.

Prepare the mobile private configuration using the real workspace, node IDs, trust and token. To install the new simulator build (signing is recorded separately from build hashes):

```sh
ASTER_APP="$PWD/apps/apple/.build/DerivedData-simulator/Build/Products/Release-iphonesimulator/Aster.app"
codesign --force --deep --sign - "$ASTER_APP"
xcrun simctl install "$ASTER_SIMULATOR" "$ASTER_APP"
ASTER_CONTAINER="$(xcrun simctl get_app_container "$ASTER_SIMULATOR" studio.everglow.aster data)"
mkdir -p "$ASTER_CONTAINER/Library/Application Support/Aster/S13/$ASTER_PROFILE"
cp "$ASTER_PRIVATE_CONNECTION" "$ASTER_CONTAINER/Library/Application Support/Aster/S13/$ASTER_PROFILE/connection.json"
chmod 600 "$ASTER_CONTAINER/Library/Application Support/Aster/S13/$ASTER_PROFILE/connection.json"
xcrun simctl launch --terminate-running-process "$ASTER_SIMULATOR" studio.everglow.aster \
  -aster-profile "$ASTER_PROFILE" -aster-workspace "$ASTER_WORKSPACE"
sim-use ui --device "$ASTER_SIMULATOR" --no-raw --json
```

Use a fresh profile for first synchronization and reuse it for recovery. The simulator must already be booted; inspect its installed device state before choosing its UDID. Do not include private configuration in screenshots/logs. Use fresh UI snapshots to select `aster.project.<projectId>` and `aster.document.<itemId>`. Inspect the actual WKWebView and capture screenshots; do not use bridge ACK alone as proof of visible content.

Required actual checks:

1. Read published Markdown/plain text with Chinese, emoji, code and >1 MiB text. Scroll to the end and copy a code block to the native clipboard. Change appearance/font size and verify readable layout. There is no phone editor/save control.
2. Hold a body back while its metadata arrives: display says body not downloaded/downloading, distinct from an initialized empty file. Missing, unstable or denied sources retain their published body and show the source error.
3. Disconnect routes after a body has arrived: reader says saved on this device. Recover network/foreground and observe real updated content. Reconnect LAN/cloud using identity-verified routing with actual identities; a loopback-only run does not establish Bonjour, TLS or route priority.
4. Tap `aster.reader.reload`, verify the same Rust text is restored, and exercise Home/foreground, close/open and process termination/relaunch. Navigate quickly between two documents to check stale callbacks. Confirm cleanup errors remain visible.
5. Catalyst: sign/open the actual Release-maccatalyst app with its private `-aster-socket`; open `aster.sources.manage`. Use `aster.sources.choose` for one text file and `aster.sources.choose-folder` for a directory. In the folder picker, select the directory itself and verify Open is enabled without selecting a child file. Verify the selected folder's documents are actually published and readable, including a nested text file; the source selection must show the entire folder. Cancel each picker and alternate file/folder selection to verify the fixed configurations and absence of commands on cancellation. Edit/atomically replace/move/delete source files, stop publication, and restart both app and daemon. Verify stable identities and daemon access while the app is closed. Capture the actual UI using computer use when unlocked.

For the failed-first-open recovery regression, retain the exact same daemon database/configuration/socket and published Item throughout these additional steps. Never reinitialize it during recovery:

1. With the real project/document list visible, stop only that fixture daemon in its owning terminal. Select the document while it is down and wait for the actual open error. Keep the selection and library open. This must exercise a failed first reader creation, not just a reader that was already observing.
2. Update the synthetic source with a unique recovery marker, then restart `"${CARGO_TARGET_DIR:?}/debug/aster-daemon" --config "$ASTER_DAEMON_CONFIG"` without `--initialize`. Confirm the same `ASTER_NODE`. Without navigating back/reselecting or reopening the library, observe the fresh marker in the WKWebView from the new Rust reader. An old cached body or a connected badge alone does not pass this check.
3. Start with an observing reader, stop the same daemon until the reader's existing observation retries exhaust, then restart it. Confirm current content resumes. The focused lifecycle tests deterministically cover both independent-stream event orders; a natural daemon run alone does not establish which order occurred.
4. While opening is pending, click Reload reader repeatedly, then restore the daemon. Confirm the selected body resumes; the focused tests assert at most one open and one pending intent during the same busy condition. Also click Reload with a healthy connection and confirm the Rust reader and page recover together.
5. Close the library while retry is waiting, then restore the daemon. It must remain closed until Open is explicitly requested. No source registration, select or deselect operation is replayed during these reader checks. Record real body arrival separately from the scheduling contract results, and do not increase timeouts to make the checks pass.

Catalyst computer use may be explicitly marked skipped if the machine is locked under the user's exception. Keep its concrete blocker and successful macabi build separate. That exception does not waive iOS, Rust, renderer, actual source permissions, or the later LAN discovery multi-node behavior requirements. No runtime acceptance is claimed by this candidate README.
