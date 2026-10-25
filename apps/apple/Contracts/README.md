# Apple conversation consumer

The Apple conversation UI consumes generated `AsterFfiApple` declarations and
is connected to the app's library and native navigation. Swift owns input drafts,
focus and display lifetimes; Rust owns persistence, command identity, delivery
and execution state. This document describes the source contract and validation
entry points, not proof that a newly built app has run on a device.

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
display IDs; each Message Item remains one renderer turn.

`ConversationCommands` retains native input drafts and at most 64 real prepared
handles. Preparation freezes an ID and the exact input until it returns; an
explicit preparation retry uses both unchanged. Preparation errors do not become
fake queue receipts. Owner receipts, relay acceptance, delivery uncertainty,
publication pending and withdrawal arbitration remain separate Rust facts.
No input, command, approval or external execution is automatically replayed.
Stop/steer use a specific receipt's complete generation/thread/turn target;
approval/question forms retain the full typed request token, including ordinal
and the distinction between integer and string request IDs. Request expiration
and responding status come from Rust, not a Swift deadline or state machine.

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

The daemon mounts `ExecutionService` when its explicit execution configuration is
present. A document-only endpoint fails the execution Describe handshake.
Catalyst connects through the daemon's authenticated Unix endpoint. On mobile,
`AsterLibrary::conversations()` borrows the library's Rust `CommandRuntime` through
`AsterConversations::from_runtime`; the command runtime owns route choice,
persistent preparation, same-ID recovery and relay delivery. The view does not
create a second Owner or network client. See the
[command runtime contract](../../../crates/aster-ui/src/command_runtime/README.md).

`durableCommands()` exposes the persistent runtime when present. The separate
explicit-client API retains prepared handles for its live view; a receipt alone
is not a complete retry envelope. Unknown outcomes, owner withdrawal, relay
withdrawal and `TooLate` remain distinct facts. Reopening a durable mobile queue
does not authorize blindly resending uncertain external effects.

Real model, Apple input/IME, offline route and cleanup behavior still require
execution on the configured hosts. Synthetic protocol and UI fixtures establish
only their stated contracts.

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
  CODE_SIGNING_REQUIRED=YES CODE_SIGN_IDENTITY="$ASTER_SIGNING_IDENTITY" build-for-testing
cargo build --locked --offline -p aster-runtime --example conversation_binding_fixture
```

The successful central run used an existing test build, then signed its products
explicitly with that identity from inner bundles to the App. The next-build
command above selects the same identity directly; still verify the complete
product before starting the fixture. This supersedes the ad-hoc signing line in
the original frozen command handoff. This sequence applies only to the
built-product copies below.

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
admission, exact-handle duplicate receipt, a typed Unicode body, window release,
close/reopen and surviving owner receipts, running steer/interrupt, secret
questions, original approval responses and rejected stale tokens. Their only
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
