# Aster Apple host (S01)

This is Aster's independent SwiftUI host and `aster-ffi` consumer, using the existing Weft Document Item and Rust state stream. Tuist declares iPhone, iPad and Mac Catalyst destinations. The minimal page edits an isolated local document on both hosts to validate the binding, SQLite persistence and shutdown. S13 will replace this fixture flow with the read-only phone and daemon-backed desktop product flow. WKWebView integration consumes S12 later; this stage neither packages a renderer fixture nor claims Agent, synchronization or remote execution support.

## State and lifecycle

`AsterLocalStore` owns one SQLite Owner and its direct Rust Client in the fixed `aster` namespace. Creation returns the real Item identity and durable receipt. `AsterDocumentSession.states()` supplies coalescing, typed metadata/body snapshots with independent versions, save outcomes and receipts. Missing body data remains distinct from an initialized empty string. Both save methods require the draft's original version.

Swift keeps editor drafts and frozen submitted requests. It clears a submitted draft only on the matching Rust command/version receipt, with both `durable` and `applied`. Unknown requests remain available for explicit retry across session close/open; observing equal text does not prove a save succeeded. Unsaved drafts are in memory and do not survive process termination.

Open and close transitions are serialized and coalesce foreground/background changes. Closing waits for submitted writes, closes the document, drains the stream, closes the stream handle, and closes the local store. All cleanup steps run even after an earlier error. `.inactive` does not close the database; `.background` requests closure and `.active` reopens it. This is a foreground host, with no background execution or force-termination cleanup guarantee.

The database is `Application Support/Aster/S01/<fixture>/aster.sqlite` inside this App's data area. `-aster-fixture` accepts a short ASCII identifier; `-aster-workspace` defaults to `aster-local`. Every runtime check should use a fresh fixture and reuse that identifier when checking recovery. The one S01 document is explicitly bootstrapped with the stable `s01-document` creation command and original title. Repeating that creation command returns the same Item and never overwrites later title/body edits. No UserDefaults mirror or other database is used.

## Coordinated build

Run from the Aster repository/worktree root. The main agent must serialize these commands with other heavy builds. They reuse the actual Cargo target directory, enforce two build jobs and disable incremental compilation.

```sh
cargo test --locked -p aster-ffi
python3 tools/apple.py --offline sources
python3 tools/apple.py --offline bindings
python3 tools/apple.py --offline build --platform simulator
python3 tools/apple.py --offline build --platform catalyst
```

`--offline` is optional when the coordinator needs to fetch the already pinned dependencies. Install missing Rust targets separately before building. Required targets are `aarch64-apple-ios-sim` and `aarch64-apple-ios-macabi`; `bindings --device-slice` also includes `aarch64-apple-ios` for device compilation. Simulator acceptance does not validate a physical iPhone or iPad.

The resolver reads Cargo metadata, checks Weft/runtime/macros belong to the same source and locates `tools/weft-bindgen/Cargo.toml` there. That generator must use the very same UniFFI checkout. It never discovers a neighboring fork, copies a generator, or uses a separately compiled probe binary. The pinned Weft/fork revision must first include M03's macabi support. A local path graph is development evidence, explicitly reported as such; it is not a published fixed-source acceptance.

Generation writes `.artifacts/apple/bindings/artifacts/apple` and a source/hash receipt. The build stages only a symlink at `apps/apple/.build/RustPackage`, verifies the receipt has not changed, and checks the XCFramework plist **and each Mach-O platform**. The app and embedded Rust framework must both be `IOSSIMULATOR` or `MACCATALYST`, as appropriate. A normal macOS slice is rejected. Source changes during generation/build invalidate that result. Generated Swift, frameworks, projects, databases and evidence are ignored by Git.

`build` only generates and compiles; it neither signs for local execution, installs nor launches. Build reports always say `runtime: not run`. Evidence is under `.artifacts/apple/evidence/`.

Catalyst uses the `generic/platform=macOS,variant=Mac Catalyst` destination without
a global `-sdk macosx` override. The failed S01 command combined both: SwiftPM
emitted `Release-maccatalyst/AsterFfiApple.o`, while the app's link file list referred
to `Release/AsterFfiApple.o`. Let the destination select the SDK and variant, as
recommended by [Apple's build guidance](https://developer.apple.com/documentation/xcode/creating-a-multi-platform-binary-framework-bundle).
No object file is copied and no product directory is overridden. The corrected
Catalyst command still requires a successful coordinated build and separate runtime
validation; the existing Rust/bindings artifacts do not need regeneration.

## iPhone simulator operation

Select an installed simulator UDID and substitute it below. These are separate, coordinator-run commands, after a successful simulator build. The fixture identifier must be new for the first launch; keep it for the restart.

```sh
ASTER_SIMULATOR='<installed simulator UDID>'
ASTER_FIXTURE="s01-$(date +%Y%m%d%H%M%S)"
ASTER_APP="$PWD/apps/apple/.build/DerivedData-simulator/Build/Products/Release-iphonesimulator/Aster.app"
xcrun simctl boot "$ASTER_SIMULATOR"
xcrun simctl bootstatus "$ASTER_SIMULATOR" -b
codesign --force --deep --sign - "$ASTER_APP"
xcrun simctl install "$ASTER_SIMULATOR" "$ASTER_APP"
xcrun simctl launch --terminate-running-process "$ASTER_SIMULATOR" studio.everglow.aster -aster-fixture "$ASTER_FIXTURE"
sim-use ui --device "$ASTER_SIMULATOR" --no-raw --json
```

Skip `simctl boot` when that simulator is already booted. Signing changes the app after its compile hash was recorded: preserve the build report, then record the signed app/installed executable hash separately in the runtime evidence.

Use fresh accessibility snapshots to locate the controls. The identifiers are stable; when a Form section is outside the visible window, `sim-use gesture scroll-up --device "$ASTER_SIMULATOR" --json` scrolls toward later content. Use `scroll-down` to return and take a fresh `ui` snapshot after each scroll. Save actions and inputs remain native Swift controls.

```sh
sim-use tap --id aster.title.clear --device "$ASTER_SIMULATOR" --json
sim-use tap --id aster.title.input --device "$ASTER_SIMULATOR" --json
sim-use type 'S01 saved title' --device "$ASTER_SIMULATOR" --json
sim-use tap --id aster.keyboard.done --device "$ASTER_SIMULATOR" --json
sim-use tap --id aster.title.save --device "$ASTER_SIMULATOR" --json
sim-use ui --device "$ASTER_SIMULATOR" --no-raw --json
sim-use tap --id aster.body.clear --device "$ASTER_SIMULATOR" --json
sim-use tap --id aster.body.input --device "$ASTER_SIMULATOR" --json
sim-use type 'S01 persistent body' --device "$ASTER_SIMULATOR" --json
sim-use tap --id aster.keyboard.done --device "$ASTER_SIMULATOR" --json
sim-use tap --id aster.body.save --device "$ASTER_SIMULATOR" --json
sim-use ui --device "$ASTER_SIMULATOR" --no-raw --json
```

Wait for each Rust channel's `.outcome` to show `acknowledged`, `pending=0`, and its `.receipt` to show `durable=true applied=true`. Confirm `aster.saved.title` / `aster.saved.body` match the input and save `aster.item-id`. `sim-use type` uses ASCII HID input; use `sim-use paste` for Unicode persistence samples and label that as paste, not IME validation.

After scrolling back to the lifecycle controls, exercise graceful close/open and then process restart:

```sh
sim-use tap --id aster.close --device "$ASTER_SIMULATOR" --json
sim-use ui --device "$ASTER_SIMULATOR" --no-raw --json
sim-use tap --id aster.open --device "$ASTER_SIMULATOR" --json
sim-use ui --device "$ASTER_SIMULATOR" --no-raw --json
xcrun simctl launch --terminate-running-process "$ASTER_SIMULATOR" studio.everglow.aster -aster-fixture "$ASTER_FIXTURE"
sim-use ui --device "$ASTER_SIMULATOR" --no-raw --json
sim-use screenshot --device "$ASTER_SIMULATOR" --output .artifacts/apple/simulator-reopened.png --json
```

Assert the graceful close reaches `Closed` with no host error, reopen reaches Rust phase `ready`/availability `ready`, and both reopen paths preserve the exact Item ID, title and body. Also background/foreground once, confirm recovery, and launch a second fresh fixture to confirm it has an empty independent document. Inspect the simulator data container with `xcrun simctl get_app_container "$ASTER_SIMULATOR" studio.everglow.aster data` when recording the actual SQLite path; do not edit the database from a second writer.

## Mac Catalyst operation

After the separate Catalyst build, sign and launch the actual macabi app:

```sh
ASTER_CATALYST_APP="$PWD/apps/apple/.build/DerivedData-catalyst/Build/Products/Release-maccatalyst/Aster.app"
codesign --force --deep --sign - "$ASTER_CATALYST_APP"
open -n "$ASTER_CATALYST_APP" --args -aster-fixture "s01-catalyst-$(date +%Y%m%d%H%M%S)"
```

Use computer use to read the real window, edit title and body, observe their Rust receipts, close/open, quit/relaunch with the same fixture, and check identity/content recovery. Record screenshots and the installed/signed artifact identity. If local signing, installation or UI launch is blocked, record that concrete failure and mark Catalyst runtime **skipped/blocked**; a successful macabi compilation remains a separate build result.

## Validation status

S01 implementation includes real SQLite binding-surface tests for identity, Unicode body persistence, independent versions, stale-version rejection, exact duplicate receipts, workspace isolation, independent subscribers, drop cancellation and explicit close/reopen. These Rust tests call the FFI wrapper directly; generated Swift behavior requires the separate host runs. They are prepared for the coordinator; adding these tests is not evidence that they ran.

The implementation worktree performed only offline metadata/source checks, formatting and syntax checks. Rust tests, binding generation, Swift compilation, simulator UI and Catalyst UI remain coordinated acceptance steps. No M0 runtime completion is claimed here.
