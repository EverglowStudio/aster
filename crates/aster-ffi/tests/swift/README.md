# Generated Swift conversation contract

`Sources/ConversationSmoke` imports the official generated `AsterFfiApple` package.
It contains no handwritten binding declarations or alternate business RPC. The
native fixture mounts the production Weft router and `ExecutionService` around a
real SQLite execution owner, using a synthetic protocol subprocess. This is
an ABI/typed-consumer contract, not an installed-model or Apple UI/IME test.

The consumer creates a task, sends immutable input, repeats the same command,
reads one-entry metadata pages, checks the typed membership/cause identities and
SQL-filtered conversation page, then reads a typed assistant entry/body. It closes
one stream from a cancelled waiter and checks that a direct reader close still
reports cancellation. Independent close calls drain the reader. The surviving
stream receives the final closed snapshot before EOF, and a later page request
throws `AsterError.Failure` with code `Closed` and a correlation ID.
The runner signals the fixture to drain/reap before
its temporary database/project are removed. Failure exits nonzero and leaves
only synthetic evidence. Existing Apple document app product files are not changed.

An Apple Silicon Mac can execute these sequential commands from the Aster
repository root with the fixed dependencies already available. The Apple build
helpers resolve and check the pinned Weft/UniFFI sources and return the Cargo
artifact path for the corresponding generator.
The literal `ASTER_S11_BINDINGS` name is consumed by the checked-in Swift package.

```sh
export CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=1 CARGO_NET_OFFLINE=true
python3 -B - <<'PY'
import json
import os
from pathlib import Path
import sys
sys.path.insert(0, "tools")
from apple_sources import build_generator, sources
facts = sources(True)
out = Path(".artifacts/s11-swift")
out.mkdir(parents=True, exist_ok=True)
(out / "sources.json").write_text(json.dumps(facts, indent=2) + "\n")
generator = build_generator(facts, {**os.environ, "CARGO_TARGET_DIR": facts["cargo_target_directory"]})
(out / "generator.path").write_text(str(generator))
PY
export CARGO_TARGET_DIR="$(python3 -c 'import json; print(json.load(open(".artifacts/s11-swift/sources.json"))["cargo_target_directory"])')"
cargo build --manifest-path "$PWD/Cargo.toml" --locked --offline -p aster-host --example conversation_binding_fixture
"$(cat .artifacts/s11-swift/generator.path)" artifacts build --release \
  --manifest-path "$PWD/crates/aster-ffi/Cargo.toml" --target apple --managed-layout \
  --package-dir "$PWD/.artifacts/s11-swift/bindings" --apple-target aarch64-apple-darwin --no-format
export ASTER_S11_BINDINGS="$PWD/.artifacts/s11-swift/bindings/artifacts/apple"
```

For the smoke plus the app models and real WebKit, follow the
[native macOS contracts](../../../../apps/apple/Contracts/README.md#native-macos-contracts).
To run only the smoke, use the same artifacts.

```sh
swift build --configuration release --package-path crates/aster-ffi/tests/swift --scratch-path .artifacts/s11-swift/swift --jobs "$CARGO_BUILD_JOBS"
python3 crates/aster-ffi/tests/swift/run.py --fixture "$CARGO_TARGET_DIR/debug/examples/conversation_binding_fixture" --consumer .artifacts/s11-swift/swift/release/ConversationSmoke --evidence .artifacts/s11-swift/run
```

Use the release Rust FFI and Swift consumer, matching the formal Apple product
profile. Unoptimized Rust polling on a Swift cooperative thread can exhaust its
smaller stack; a successful release run does not validate the debug profile.

The last command builds nothing; it runs the existing fixture and consumer with
15-second startup, 60-second consumer and 15-second cleanup deadlines. The Rust
fixture also has its own 120-second ceiling. Check both exit codes, the consumer
JSON and `fixture.close.json`; a generated package alone is not a passing run.

The existing formal mobile/Catalyst generation path remains:

```sh
python3 tools/apple.py --offline bindings
```

It validates generated slices and source guards. Apple conversation controls
consume these exported types. `AsterLibrary::conversations()` borrows the
document replica/IPC client. `AsterConversations::connect_daemon` requires an
actually registered execution service and rejects a document-only endpoint.
Rust hosts can inject direct/routed `ExecutionClient` and relay clients using
`AsterConversations::from_clients`; host execution integration owns that host assembly and endpoint auth.
Apple normal dependencies contain no `aster-runtime`, `aster-host`, native Codex
adapter or PostgreSQL feature. The fixture's dev-only native graph is separate.

The current consumer uses async `durableCommands()` and the actual daemon's
Unix preparation/outbox API. Regenerate its Swift package for this interface;
explicit same-ID preparation must return the existing receipt and input identity.
