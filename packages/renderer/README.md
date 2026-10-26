# Aster embedded renderer

A display-only React surface for the Apple host. It renders conversation windows, Markdown documents, plain text, code, and collapsible tool output. Swift owns navigation, input, IME, approval forms, send/stop/retract controls, and the WebView lifetime. Rust owns the business state. This package has no WASM business bridge, database, independent Web product, or Electron app.

`ConversationView` receives the validated turn projection from Rust through Swift.
Its `conversation`/`document` discriminants name display views; Weft's Metadata,
Text and Structured content kinds, dynamic business types, and contains/causes
relations stay in Rust. A conversation has no embedded body in this protocol;
each turn retains its own pending or ready body. The typed window tests cover
this boundary without adding another graph model or query API to the renderer.

The root Bun workspace, React 18, Vite 8, and Tailwind 4 setup follows the inspected `siuper-core` shared UI. Markdown uses [react-markdown 10.1.0](https://github.com/remarkjs/react-markdown/tree/10.1.0) and [remark-gfm 4.0.1](https://github.com/remarkjs/remark-gfm/tree/4.0.1). The existing local dependencies had no Markdown parser. No renderer code or generated bindings are copied from the demo.

## Build and validation

Use Bun **1.4.0**, as pinned by the root `packageManager`. From the Aster repository root:

```sh
bun install
bun run renderer:typecheck
bun run renderer:test
bun run renderer:build
bun run renderer:build:fixture
bun run renderer:test:browser
```

The initial installation must generate the root `bun.lock`; commit that lock with this package after validation. Subsequent installations use `bun install --frozen-lockfile`. The implementation worker intentionally did not install dependencies, generate a speculative lock, compile, or execute tests. These commands must be scheduled by the integration owner.

`renderer:test:browser` uses the installed Google Chrome through Playwright, one worker, no automatic retries. `renderer:test:webkit` selects Playwright WebKit when that engine is already available; installing browser engines is a separate integration decision. It does not prove WKWebView/iOS execution. Both commands require the two builds above and start only a local fixture preview server on `127.0.0.1:4178`; they never build or install anything. Bun must be on the child-process `PATH`.

For visible inspection, run `bun run renderer:dev` and open `http://127.0.0.1:5178`. The fixture labels its synthetic data and lack of Rust/Agent/sync. It exercises the actual renderer/receiver through the same segmented protocol, with a bounded reference sender. Its sidebar is test tooling and does not ship in the host artifact. The fixture uses no clipboard or external navigation substitute; its footer reports the exact display action sent to the host.

Outputs:

| Output | Purpose |
| --- | --- |
| `dist/index.html`, `dist/renderer.js`, `dist/renderer.css` | Local resources to include in the Apple bundle |
| `dist-fixture/` | Synthetic browser inspection and protocol acceptance |
| `<aster>/.artifacts/renderer/` | Playwright results, screenshots, retained failure traces, JSON report |

The host build is a classic IIFE and a separate stylesheet, so it does not require a server, module loading from an opaque file origin, dynamic imports, or private WKWebView file-access settings. Vite library mode builds only `src/main.tsx`; `host/index.html` references those two local assets. The fixture is a separate Vite entry and output directory. The browser suite checks the built host page through `file://`, as well as the built fixture through HTTP.

Tests cover atomic transfer, UTF-8 boundaries, duplicate/late frames, sequence gaps, incomplete commits, an over-2-MiB Unicode document, limits, coalescing, WebView reconstruction, safe Markdown, exact host copy/link actions, anchored scrolling, live-tail following, selection, themes, fonts, and narrow layouts. Screenshots are captured for human inspection; no screenshot baseline is silently accepted. DOM ACK is not a paint measurement, and these tests do not establish performance, Agent, persistence, synchronization, or native-input acceptance.

## WKWebView integration

1. Bundle only `dist/`, and load its `index.html` using `loadFileURL(_:allowingReadAccessTo:)` with access limited to the renderer assets directory. Register the `asterRenderer` script message handler before loading. Keep a weak handler/proxy or explicitly remove the handler when closing the host.
2. Receive structured events through `window.webkit.messageHandlers.asterRenderer.postMessage(event)`. The renderer emits `ready` after mounting. A fresh WebView chooses a fresh random `session`; use exactly that value in its transfers. If the initial ready event was missed, call `window.AsterRenderer.ready()` using a constant script body. Do not create a second renderer in the same document.
3. Convert the Rust display DTO into a JSON **logical envelope** matching `src/protocol.ts`. Encode once as UTF-8. Transfer it with the protocol below. Do not interpolate content into executable JavaScript.
4. Send a serialized transport frame as a structured argument to `callAsyncJavaScript`, for example:

```swift
// frameJSON is UTF-8 JSON produced by the native display sender.
let result = try await webView.callAsyncJavaScript(
    "return window.AsterRenderer.receive(frame)",
    arguments: ["frame": frameJSON],
    in: nil,
    contentWorld: .page
)
```

The async signature above was checked in the local WebKit Swift interface. `receive` returns `accepted`, `duplicate`, `stale`, or `rejected`; this return value does **not** replace the ACK event. A successfully evaluated JS call is not confirmation that a complete window was committed.

5. Only honor main-frame events from the expected bundled page and current WebView/session. Validate protocol version, identity, generation, sequence, event kind, and allowed display action fields on the native side. Native navigation policy must cancel page-initiated external navigation and new windows. Open approved external links through native APIs; resolve relative links only to already-published Document Items within the selected source scope. Never expand publishing scope because of a Markdown link.
6. On `webViewWebContentProcessDidTerminate`, release the old sender/ACK state and reload the resources. Await the new session's `ready`, then send a current snapshot. Close/destroy removes script handlers, subscriptions, and sender timers. The renderer releases its assembly and React root on `pagehide`.

Actual Swift sender/handler integration and native display actions belong to Apple document app/Apple conversation UI. The executable `fixture/sender.ts` is the reference transport algorithm, not a claim that the native implementation already exists.

## Segmented transport

Protocol version is `1`. Numbers are nonnegative safe JS integers, and transfer `generation`/`sequence` start above zero. The host monotonically increases generation when discarding a transfer, recovering from a timeout/protocol error, or changing display scope. Only a **snapshot** can begin a newer generation. Within a generation, snapshots may advance over skipped sequences; patches require exactly the immediately previous committed sequence. The receiver never reorders data.

Every frame includes:

```json
{"protocol":1,"session":"the-ready-session","generation":1,"sequence":1}
```

The logical document sent in chunks is one of:

```json
{"protocol":1,"session":"the-ready-session","generation":1,"sequence":1,"kind":"snapshot","view":{"kind":"document","id":"document-item-id","title":"Notes","subtitle":null,"appearance":{"theme":"system","font":"system","scale":1},"body":{"state":"ready","blocks":[{"id":"body","kind":"markdown","text":"Hello **world**."}]}}}
```

```json
{"protocol":1,"session":"the-ready-session","generation":1,"sequence":2,"kind":"patch","baseSequence":1,"operations":[{"kind":"appendText","turnId":null,"blockId":"body","expectedBytes":16,"text":" More text."}]}
```

`expectedBytes` is the current block text's exact **UTF-8 byte length**, not UTF-16 indices or grapheme count. The example's `Hello **world**.` is 16 bytes. The patch is rejected if its base, target identity, or expected length differs; no prefix of a failed patch is applied. `replaceBlock`, `replaceBody`, `replaceTurn`, `spliceTurns`, and `appearance` are the other explicit display operations. `turnId: null` addresses a Document body. Display state and order come from these host-supplied DTOs, not a JS business reducer.

For each logical envelope:

1. Send `begin` with `payloadKind: "snapshot" | "patch"`, the exact UTF-8 `bytes`, and `chunks` count. Await its ACK.
2. Send consecutive `chunk` frames with zero-based `index` and `data`, an independently valid Unicode string. Await the exact ACK before sending the next chunk. A chunk contains a slice of the **serialized envelope**, not an independently parsed JSON fragment. Use Unicode scalar boundaries, never split the bytes of a code point or the UTF-16 halves of a surrogate pair.
3. Send `commit` after every chunk was acknowledged. The receiver verifies count/bytes, parses and validates the complete envelope, checks that its identity and kind match `begin`, computes the entire candidate window, and publishes it atomically. It ACKs commit only after React applies the window and restores its reading position.

Representative transport frames (the chunk's bytes/count are illustrative; compute them from the actual envelope):

```json
{"protocol":1,"session":"s","generation":1,"sequence":1,"kind":"begin","payloadKind":"snapshot","bytes":350,"chunks":1}
{"protocol":1,"session":"s","generation":1,"sequence":1,"kind":"chunk","index":0,"data":"{\"protocol\":1,...}"}
{"protocol":1,"session":"s","generation":1,"sequence":1,"kind":"commit"}
```

An ACK names the exact transfer and phase. `index` is only set for a chunk:

```json
{"protocol":1,"session":"s","generation":1,"sequence":1,"kind":"ack","phase":"chunk","index":0}
```

`phase: "begin"` and `phase: "commit"` use `index: null`. Only a matching ACK may advance the sender. Duplicate begin/chunk frames are re-ACKed without appending, with duplicate chunk data checked for equality. A duplicate committed `commit` is re-ACKed without reapplying the view. Uncommitted commit duplicates wait for the original DOM commit. Older generations and other sessions are ignored.

Keep at most one unacknowledged frame. While waiting, retain only the newest bounded current window and a dirty flag; discard intermediate token patch lists. When the active transfer finishes, send that current window as a snapshot. The reference sender demonstrates 100 changes coalescing to one replacement snapshot.

For ACK loss, retry the **same current frame** or explicitly abandon the transfer and increase generation before sending a snapshot. Do not send another same-generation transfer alongside an active one. The native sender should use one bounded timeout/retry policy and report repeated failure to its owner; it must not spin on background WebViews or accumulate timers/frames. The fixture exposes retry/recovery mechanics but does not choose product timeout values.

On malformed/oversized/out-of-order/incomplete data, the receiver clears the assembly, retains the previous committed display, and emits `requestSnapshot` with a fixed reason code and the last committed sequence in the active generation (or `0`). It emits at most one recovery request until a replacement is accepted. A new valid generation abandons the previous assembly. It is safe to rebuild from the latest Rust snapshot; no JS history needs recovery.

## Budgets and content

| Bound | Value and meaning |
| --- | --- |
| Complete logical envelope / materialized snapshot | At most 8 MiB of encoded UTF-8 JSON, including identifiers and metadata |
| Chunk data | At most 256 KiB of UTF-8 before the transport frame JSON escapes it |
| Encoded transport frame | At most 2 MiB, including JSON escaping and metadata; this is an independent wrapper bound, not the retired 2 MiB snapshot limit |
| Chunks in one assembly | At most 64; actual reference splitting normally requires at most 33 |
| Unacknowledged transport frames | One |
| Conversation window | At most 128 turns |
| Content blocks | At most 256 per body, 512 over the conversation window |
| Patch operations | At most 256 per logical patch |
| IDs / labels | At most 256 / 512 UTF-16 units; IDs reject control characters |
| Appearance | Theme `system/light/dark`, font `system/serif`, scale `0.85…2` |

Encoding overhead counts. A valid stored Rust body can still need a smaller **explicit** display window if its encoded projection exceeds the display budget. Such content is rejected with `limit-exceeded`; it is never silently truncated or shown as empty. No setting reduces the real body storage/transport budgets. The large Unicode fixture is over 2 MiB and is fully reassembled.

The receiver retains one effective display and at most one bounded assembly or pending DOM commit. Old assemblies are released on error, newer generation, and close. Parsing/validation temporarily needs JSON strings and a candidate object, and React/Markdown need DOM/AST memory; the 8 MiB protocol budget is **not** a total heap/RSS promise. Small patches are checked against the size of a full resulting snapshot so cumulative appends cannot evade the limit. The sender retains one encoded transfer plus the newest bounded window, not a queue of full snapshots.

Conversation `window.start` and `window.total` describe indices in the host's directory, not locally materialized history. Nonempty `before/after` cursors are required exactly when content exists outside the window. Clicking an edge sends a `window` display request with that opaque cursor; JS never reads or expands a business directory. Body `pending`/`unavailable` stays distinct from a ready body with empty blocks. Displayed labels, timestamps, and turn/tool states are supplied by the host.

Markdown disables raw HTML and renders a fixed element allowlist. Images become alt text and never load bytes. Script/data/file/protocol-relative links are rejected; links become host-action buttons with link semantics and no `href`. Code is rendered as literal React text. There is no `dangerouslySetInnerHTML`, HTML evaluation, remote font/image fetch, or page navigation. The host CSP disables network, frames, forms, and objects; only packaged scripts/styles may load. Copy sends the exact displayed code and source/block IDs in a structured `copyCode` display event. Its text is bounded by the accepted display; the native handler must check the current position and explicitly perform clipboard writes. No success toast claims the native copy succeeded.

`openLink`, `copyCode`, and `window` are the only outbound display actions. None is a send, approval, stop, persistence, or business RPC command. Host-side validation remains required even though the renderer is bundled.

Stable block/turn keys retain DOM for unchanged content. Before a complete view changes, the renderer captures visible block anchors, relative offsets, and an intra-block selection. It restores them after commit, including prepended windows and font changes. It follows the live tail only if the reader was already near the end and the current window reaches the latest turn. Resize observations preserve the same anchor; an explicit Latest messages button restores following. A newly selected document starts at the top.

## Remaining integration evidence

The source and assertions are prepared. Dependency installation/lockfile, typecheck, unit tests, both builds, real browser runs, and visual screenshot inspection must be performed by the integration owner. Apple document app/Apple conversation UI must wire actual Rust DTOs through the Swift sender, native clipboard/navigation, teardown/rebuild, and real Apple hosts. This package does not claim those native or business acceptance results.
