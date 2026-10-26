# Apple conversation consumer

The Apple conversation UI consumes generated `AsterFfiApple` declarations and
is connected to the app's library and native navigation. Swift owns input drafts,
focus and display lifetimes; Rust owns persistence, command identity, delivery
and execution state. This document describes the source contract and validation
entry points, not proof that a newly built app has run on a device.

The 2026-10-26 durable daemon integration passed the generated Release Swift
consumer and 14 selected Catalyst XCTest cases: 11 existing conversation/durable
contracts and three owner-control/reconciliation contracts. All used real
SQLite, Connect and execution owners with the synthetic Codex protocol fixture;
both consumers and fixtures exited successfully, with no skipped tests. The
owner suite deliberately observed two execution failures before proving the
known/unknown recovery distinction. Catalyst and Simulator Release products
also built with source and Mach-O checks. These results do not cover physical
devices, real model output, manual UI/IME operation or the unoptimized Rust FFI
profile, which exhausted a Swift cooperative thread's stack during its smoke run.

`ConversationModel` owns one independent `AsterConversations` view, one metadata
page and at most four active turn readers. Each reader shows one typed entry at a
time, keeping the combined maximum of 512 blocks within content renderer's existing budget.
Native controls follow opaque forward cursors, including empty pages. Rust
validates body-version cursors. Organization changes reset live list cursors.
The default latest window follows metadata pages of 64 while retaining only the
last four rows; typed execution client has no reverse/tail API. This scan is owned and cancellable,
opens no historical bodies and adds no history cache. Its cost for large histories
must be measured centrally; it is not claimed as a constant-time tail query.
No total count is inferred from a partial page. Entry/block pairs have stable
display IDs; each Structured `aster:turn` Item remains one renderer turn. Rust
validates `aster:contains` and `aster:causes` before producing the typed DTO;
Swift consumes those facts and keeps graph classification outside the renderer.

`ConversationCommands` retains native drafts and a possible unconfirmed command
ID. Both Apple hosts use async `durableCommands()`, with no prepared handles or
Swift replay payload. Catalyst uses the existing Unix daemon; mobile uses its
existing library runtime. Rust persists intent before creating the User Item and
recovers interrupted preparation with the same ID. Unknown delivery is queried,
never automatically resent. Stop/steer keep the complete execution target;
approval/input keep the full live token, including request ID kind and ordinal.
Expired requests are revoked by the complete Rust observation. An unavailable
response payload remains query-only and is never reconstructed from a receipt.

`NativeConversationInput` keeps its UIKit text view and first responder across
stream updates. It does not replace marked text or submit while composing.
Return inserts a newline; Command-Return and the Send button explicitly submit.
The draft remains editable while a command waits, and an acknowledged preparation
only clears an unchanged draft. Secret answers use a native secure field.

Selection retires reader streams, cancels their tasks and awaits close before
opening the replacement window. `ConversationDrain` retains each resource in an
independent, serialized task: cancelling a query or close waiter cannot cancel
its generated Rust close future. Late reader, action and prepared-command
results use the same ownership rule. Action acquisition remains cancellable and
is joined before closing its controller. Background/library close has one shared
owned task, joins query and drain tasks, awaits command observations, actions and
the view, and preserves cleanup errors, including cancellation errors. Accepted
execution remains owned by Rust; closing UI does not interrupt
or withdraw it. The App integration must await this close before closing its
existing library. Input drafts survive this in-process close/open; process-death
draft persistence is not implemented.

The shared WKWebView coordinator keeps the original Apple document app transfer timeouts,
budgets, generation fencing, commit ACK and recovery. The additional consumer
accepts code-copy/link events only for Items in the committed display window.
JavaScript receives display data, never command capabilities, drafts or requests.
Renderer `total: null` is restricted to a native-controlled window with no cursor;
all existing known-total constraints remain. A missing body has `pending` status,
not a fabricated completed or empty assistant reply. Oversized encoded snapshots
fail visibly without truncation; four individually valid large turn bodies can
still exceed the existing aggregate 8 MiB display budget.

## Execution and recovery wiring

The daemon mounts `ExecutionService` on its execution endpoints and the separate
`DurableCommands` service only on private Unix. Document-only endpoints fail the
durable Describe handshake. `AsterLibrary::conversations()` reuses its original
DaemonClient on Catalyst and borrows its CommandRuntime on mobile. Catalyst has
no Owner, replica or RouteSession; the daemon's runtime uses its direct execution
handle and existing OutgoingStore. See the
[command runtime contract](../../../crates/aster-ui/src/command_runtime/README.md).

`AsterConversations::durable_commands` is async on both platforms so Unix can
validate Describe and acquire its first complete snapshot. Regenerate the real
Swift declarations before building the app and smoke consumer. Closing a Unix
view drains its bounded calls and observation, leaving preparation with the daemon.
The actual Catalyst contracts now use OutboxEntry and the real daemon fixture;
unknown facts are refreshed without submitting another command. The mobile
contracts continue to exercise the same shared typed action API.

Catalyst additionally reads `durableCommands().receipts(after:limit:)` using an
independent owner cursor. Receipts accepted from other clients expose the same
complete turn target even without a daemon outbox row. The explicit
`reconcile(conversationId:)` action uses the existing ExecutionControl service on
the same Unix connection; it reads/resumes the registered original thread and
does not submit a command. These two methods require a daemon action handle;
the mobile product keeps its original outbox/refresh path. Both Unix operations
participate in the same bounded call ownership and view-close drain.

Real model, Apple input/IME, offline route and cleanup behavior still require
execution on the configured hosts. Synthetic protocol and UI fixtures establish
only their stated contracts.

## Owner controls and explicit recovery contracts

`ConversationOwnerFFIContracts` is an independent **three-test** Catalyst suite:

- `testMobileRunningReceiptWithoutDaemonOutboxSupportsExactControls` submits
  through a real mobile SQLite/RouteSession/TLS library, then uses the product
  `ConversationCommands` over Unix to steer/interrupt the complete owner target.
  The original remote command never gets a daemon outbox row, including after
  closing and reopening the view.
- `testKnownUnknownExplicitReconciliationCompletesOriginalTurn` submits through
  the durable product action, observes the actual failed daemon, requests its
  restart and explicitly reconciles the original known turn to Completed.
- `testUnknownWithoutTurnIdentityRemainsUnknownAfterReconciliation` exercises
  the same flow with no durable turn ID and requires OutcomeUnknown to remain.

Both recovery cases check the original thread and acceptance identity, exactly
one `turn/start`, one explicit `thread/read` and one `thread/resume`. Refresh is
checked separately and must leave Unknown without invoking readback. No replacement
send, timer-based success or fabricated receipt is used. Codex output is still
the existing synthetic protocol subprocess, not a model result.

Rebuild `aster-host --example conversation_binding_fixture` and regenerate the
actual native/macabi Swift bindings after the Rust API change. Start this suite's
fixture with `ASTER_CONVERSATION_OWNER_CONTRACTS=1`; the normal smoke and original
two-test suite do not require this variable. The opt-in fixture adds a private TLS
endpoint and these handshake paths: `mobileConfiguration`, `calls`, `stopped`,
`restartRequest`, `restarted`. The restart gate only opens the same daemon after
its real failed owner/runtime/listener/storage drain. The consumer initiates
reconciliation through generated product FFI. A successful three-test run records
exactly two expected execution failures/restarts in the final fixture result.

The central ignored harness selects only `ConversationOwnerFFIContracts` and
requires exactly 3 passed, 0 failed/skipped/expected failures. Keep the existing
15/60/15-second runner limits, 50-second XCTest limit and 15-second eventual
assertion deadline. Run it separately from the unchanged original two-test suite,
with a fresh App profile and fresh evidence directory; the checked-in
`run-consumer.py` still selects the original two tests. Refresh the generated
Apple project so its Tests glob includes the new source file.

The native counterparts are the exact `mobile_execution` tests
`daemon_commands::mobile_running_without_daemon_outbox_is_controlled_by_unix_owner_receipt`
and `daemon_commands::unix_durable_explicit_reconcile_reads_original_thread_without_restarting_turn`.
No compilation or test execution is claimed by this source repair.

## Validation commands

Run from the Aster repository root using two build jobs and no incremental
compilation. Serialize work sharing a build cache. Existing reader, link,
transfer and command assertions and deadlines remain unchanged.

```sh
export CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 CARGO_NET_OFFLINE=true
python3 tools/apple.py --offline sources
# Only generate if the source-guarded central binding receipt is absent or stale.
python3 tools/apple.py --offline bindings
bun run --cwd packages/renderer typecheck
bun run --cwd packages/renderer test
python3 tools/apple.py --offline renderer
python3 tools/apple.py --offline build --platform simulator
python3 tools/apple.py --offline build --platform catalyst
```

`ConversationPresentationTests` (four) and `ConversationInputTests` (two) are
new UIKit/typed-display contracts. Run them with the three existing Apple document app test
classes on the chosen simulator, using its actual UDID and the integrated
generated workspace. This includes all original reader/link/transfer assertions.

```sh
xcodebuild -workspace apps/apple/Aster.xcworkspace -scheme Aster \
  -configuration Release -destination "platform=iOS Simulator,id=${ASTER_SIMULATOR_UDID:?}" \
  -derivedDataPath apps/apple/.build/DerivedData-simulator -jobs 2 \
  ARCHS=arm64 ONLY_ACTIVE_ARCH=YES CODE_SIGNING_ALLOWED=NO CODE_SIGNING_REQUIRED=NO test
```

Prepare the Catalyst test binary before starting the original typed execution client fixture, whose
120-second lifetime must not include a build. Use the already-authorized Apple
Development identity `BA9E5F7FC987E6B9EA69B27D7811FF46FCC5C979`, Team
`988X5R3XCJ`, for this central Mac test product. The ad-hoc/no-Team product was
rejected by hardened-runtime library validation before any test case in
`catalyst-r1-ffi-contracts-02`; ad-hoc signing is not a working test-host recipe.

```sh
: "${ASTER_SIGNING_IDENTITY:?select your existing Apple Development identity}"
xcodebuild -workspace apps/apple/Aster.xcworkspace -scheme Aster \
  -configuration Release -destination 'platform=macOS,variant=Mac Catalyst' \
  -derivedDataPath apps/apple/.build/DerivedData-catalyst -jobs 2 \
  ARCHS=arm64 ONLY_ACTIVE_ARCH=YES ENABLE_TESTABILITY=YES CODE_SIGNING_ALLOWED=YES \
  CODE_SIGNING_REQUIRED=YES CODE_SIGN_STYLE=Manual DEVELOPMENT_TEAM=988X5R3XCJ \
  CODE_SIGN_IDENTITY="$ASTER_SIGNING_IDENTITY" build-for-testing
cargo build --locked --offline -p aster-host --example conversation_binding_fixture
```

The successful central run used an existing test build, then signed its products
explicitly with that identity from inner bundles to the App. The next-build
command above selects the same identity directly; still verify the complete
product before starting the fixture. This supersedes the ad-hoc signing line in
the original frozen command handoff. This sequence applies only to the
built-product copies below.

Keep signing enabled during `build-for-testing`: Xcode emits the test host's
development/test entitlements in that step. Signing a previously unsigned
Release app afterward does not create those entitlements; such a host can
launch without starting XCTest and exhaust the unchanged 50-second limit.

Capture each bundle's entitlements before signing and require byte-identical
entitlements afterward, plus Team `988X5R3XCJ` on all four signed bundles. Keep
the verification result and new binary hash; the pre-sign build hash no longer
identifies the executed binary. Do not alter entitlement policy or the generated
binding package to fix a test-product signature.

```sh
ASTER_CONTRACT_TEST_PRODUCTS=apps/apple/.build/DerivedData-catalyst/Build/Products/Release-maccatalyst
for ASTER_SIGNING_BUNDLE in \
  "$ASTER_CONTRACT_TEST_PRODUCTS/aster_ffiFFI.framework" \
  "$ASTER_CONTRACT_TEST_PRODUCTS/Aster.app/Contents/Frameworks/aster_ffiFFI.framework" \
  "$ASTER_CONTRACT_TEST_PRODUCTS/Aster.app/Contents/PlugIns/AsterTests.xctest" \
  "$ASTER_CONTRACT_TEST_PRODUCTS/Aster.app"
do
  codesign --force --sign "$ASTER_SIGNING_IDENTITY" --options runtime \
    --timestamp=none --preserve-metadata=identifier,entitlements "$ASTER_SIGNING_BUNDLE"
done
codesign --verify --deep --strict "$ASTER_CONTRACT_TEST_PRODUCTS/Aster.app"
```

The workspace evidence `.artifacts/aster-s14-central/catalyst-signing-01/report.json`
records unchanged entitlements, verification exit 0 and the signed App binary
SHA256 `98d4c11b4a5256e463b5fafd50cec9ebd0c3cbac088cb591f66c5f09739160a0`.
`catalyst-r1-ffi-contracts-03/report.json` in the same evidence root records the
subsequent successful run. Aster's `.artifacts/s14-catalyst-r1-ffi-03/` contains
`s14-tests.json`, `summary.json` and `fixture.close.json`: two tests passed,
consumer/fixture exits were 0, and the fixture closed without failure and was
reaped. These are central execution results; the source worker did not run the
commands. Store, Connect and execution
owner were real, while Codex output remained synthetic. This does not establish
real conversation UI, Chinese IME, the LAN discovery WebKit keyboard repair, or the pending
Host execution integration product execution/relay wiring.

Set `ASTER_S14_XCTESTRUN` to that build's exact `.xctestrun` path under
`apps/apple/.build/DerivedData-catalyst/Build/Products`, recording its hash. The
consumer rewrites only a copy of this file, preserving `__TESTROOT__` locations
and setting the synthetic fixture path through the documented test-host
`EnvironmentVariables`. No default user library is selected by the test host.

```sh
export ASTER_S14_XCTESTRUN="${ASTER_S14_XCTESTRUN:?select the prepared Catalyst xctestrun}"
python3 crates/aster-ffi/tests/swift/run.py \
  --fixture "${CARGO_TARGET_DIR:?}/debug/examples/conversation_binding_fixture" \
  --consumer apps/apple/Contracts/run-consumer.py \
  --evidence .artifacts/s14-swift/run-01
```

The original runner's startup/consumer/cleanup deadlines remain 15/60/15 seconds.
The new wrapper allows the already-built XCTest command 50 seconds and drains
only its owned process group on timeout. It requires exactly two passing tests,
zero skipped/failed/expected-failure tests and the existing fixture's clean
shutdown. Missing configuration is an error, not an XCTest skip. Retain failed
runs and use a fresh evidence directory for each attempt.

The two Catalyst contracts use the actual `ConversationModel`, generated Swift,
production Connect, SQLite and execution owner owner. They cover create/send/double-click
admission, refresh without resubmission, a typed Unicode body, window release,
close/reopen and surviving owner receipts, running steer/interrupt, secret
questions, original approval responses and revoked stale tokens. The Rust and
Swift smoke contracts separately verify explicit same-ID preparation deduplication. Their only
assistant output comes from the existing **synthetic protocol subprocess**.
The explicit `resolve-requests` file is that fixture's existing resolution gate;
it is not a product API or model-execution assertion. The contracts do not prove
real Chinese keyboard behavior, cross-device routes, offline recovery or a
real Codex response.

## Teardown repair delta (not run)

The selected teardown repair adds only native lifecycle ownership and strengthens
the first of the same two real FFI contracts. The generated Swift still calls
`rustFutureHandle.cancel()` from `withTaskCancellationHandler`; waiting for a
cancelled query alone is therefore insufficient. The repair never cancels its
drain or whole-close task, and it retains teardown errors rather than interpreting
`CancellationError` as success. Replacement queries await the previous query and
reader drain; controller replacement and final library close join the owned
action/command teardown as well.

The contract first invokes the real generated reader `close()` from an
already-cancelled task and requires its actual `CancellationError`. It then
requires the same reader's close to complete through an independent drain whose
waiter is already cancelled. This is a generated-FFI negative control, not a
substitute implementation of the binding's cancellation handler.

Native drain gates additionally hold a real old reader or command/action handle
immediately before its generated close call. Rapid select/reload, controller
replacement, and two cancelled library-close waiters must remain behind that
gate; releasing it must finish real FFI close without a cleanup error. The gate
only delays host scheduling. It cannot return a handle, close result, receipt or
assistant output. It does not instrument an in-flight Rust close future, count
internal body leases, or force a Rust Ready/openTurn handoff race. Late open
results use the same drain code; their exact Rust handoff timing still needs
central observation if required. These are unexecuted contract assertions.

The original two-test count, all original assertions, the 15-second eventual
deadline, 50-second XCTest limit and outer 15/60/15-second runner limits remain
unchanged. `run-consumer.py` is unchanged. No new binding or public Rust API is
required. The new Swift file is covered by the existing `Sources/**` glob; the
central Tuist project must be refreshed when rebuilding the consumer.

After integrating the independent delta, central validation should reuse the
unchanged official binding and renderer receipts, rebuild the affected Apple
consumer, and rebuild/run the Catalyst contract above with a fresh evidence
directory (for example `.artifacts/s14-swift/r1-01`). Do not attribute the prior
candidate's Simulator build to this changed Swift source. The renderer and
binding results remain evidence for their unchanged inputs, subject to their
normal source guards. No renderer rerun or Rust generation is required solely
by this teardown delta.

The single review is already complete. This source repair does not request another
review. The embedded Latest control in a historical window remains
backlog; display data and renderer behavior are unchanged.

## Actual UI contract for both Apple hosts

With a real configured execution endpoint, run the following on the iPhone
simulator and signed Catalyst App. Record each actual source/binding/App/renderer
hash, screenshot or AX observation and the corresponding owner/adapter fact.

- Create and continue a task through a published project. Confirm one User Item
  and one Assistant Item, stable entry IDs and real owner receipts; no fixture
  text or pre-populated body may count as model output.
- With a real Chinese input method, compose text while output streams, move the
  caret and select text. Neither streaming nor page changes may steal focus or
  commit/erase marked text. Return inserts a newline; Send/Command-Return cannot
  submit a partial composition. Type the next draft while the previous send
  waits; close/background/foreground must retain that unsent in-process draft.
- Use Controls to select a specific running turn for Supplement or Stop. Repeat
  and deliver a late control; compare the complete target and real stale result.
  Do not interpret an empty output, disconnected observation or an interrupted
  UI waiter as completion of the external turn.
- Exercise command/file/permission approvals and question choices/free-text/
  secret answers. Replace or resolve a request while its sheet is open; the old
  token must become non-actionable, with no application to its successor.
- Show queued, WaitingForInput, WaitingForProject, AwaitingResolution,
  OutcomeUnknown, relay withdrawal pending, owner Withdrawn and TooLate facts.
  Explicit retry retains the command ID/digest; reconciliation never creates
  a replacement turn. Real models that do not emit a request variant cannot
  establish that variant's execution acceptance; record protocol evidence apart.
- Follow forward/empty metadata pages and exact-version entry pages; inspect
  pending/preparing/error bodies. Scroll up during streaming, copy a code block,
  switch appearance/font scale, reload and terminate WebContent. Preserve the
  current window on a stream update; a renderer ACK does not prove painting.
- Close/switch selection/background during a read, preparation and submission.
  Confirm owned streams and active-body leases drain, cleanup failures remain
  visible, and accepted execution continues until explicitly stopped. Reopen
  and compare persisted receipts without claiming restored delivery controls.
- Reuse all Apple document app source picker, read-only document, link, timeout and close/open
  regressions. No source permission, document mutation or LAN discovery route behavior
  change is authorized by the conversation integration.

The original candidate remains frozen separately from the selected teardown repair delta.
No worktree build, test, typecheck, install, binding generation, second review or
runtime acceptance is claimed for this repair.
