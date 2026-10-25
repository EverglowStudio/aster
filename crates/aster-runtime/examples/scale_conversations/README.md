# Conversation scale driver

This native Unix example consumes a separately supplied fixed synthetic Aster corpus
through public `ProjectRepository`, `Conversations`, SQLite `Owner`, and
`aster-ui` APIs. It does not start Codex, a daemon, a transport, or an Apple app.
No dependency, production API, storage budget, or stack size is changed.

## CLI contract (schema 1)

```sh
scale_conversations prepare --input-root FIXTURE_DIR --output NEW_LIBRARY_DIR --turns N
scale_conversations measure --input-root EXISTING_LIBRARY_DIR --output NEW_REPORT_DIR --turns N
```

All three options are required, and unknown/repeated options fail. `N` is an even
number from 2 through 10,000. Formal sizes are 100, 1,000, and 10,000 **role
records**, half user and half assistant. A small correctness run can use 4.
Every assistant belongs to the preceding user record; there are no extra helper
turns. `--help` prints the Chinese CLI help.

The output's parent must already exist. Both modes atomically create the output
directory with mode `0700` and refuse any existing output, including an empty
directory or symlink. No existing directory is chmodded or removed. Failure
preserves partial output. `measure` requires a successfully prepared library,
verifies its frozen files and count, and exclusively uses
`Owner::open_existing`; it never initializes, repairs, migrates, or copies a DB.
Do not use a library concurrently with another process.

`measure` deliberately mutates the last assistant record with **one fixed
AppendText event**. It reopens that same database to verify persistence and event
receipts. A second measurement of that library fails its baseline header checks;
prepare a separate library for each formal sample. The event is durable in the
prepared journal before either mode publishes it. Idempotent replay after reopen
is a separate correctness check, not another append sample. Interrupted or failed
runs are retained; this driver does not resume them automatically.

## Prepared library and Apple handoff

`prepare` checks all 10,000 source rows against the corpus schema, alternating
roles, exact predecessor/entry/tool IDs, complete 2,048-byte UTF-8 text, count,
and manifest byte length. It freezes the first `N` original NDJSON lines and
their typed source events, flushes them to disk, then creates the SQLite Owner.
Separate SHA-256 validation of the 1,002-file manifest remains
the original corpus provenance; this driver records BLAKE3 digests of the files
it actually consumes and does not claim to recompute SHA-256.

The driver creates `synthetic-project/` with mode `0700` inside the new output,
registers it with `ProjectRepository::create_project`, and creates a conversation
with that real project ID and `owner.identity()`. This registers an empty local
execution root without selecting or publishing document files.

The library contains:

| File | Contents |
| --- | --- |
| `owner.sqlite` (and SQLite sidecars when present) | Actual product database |
| `info.json` | Schema/count, workspace/project/conversation/node IDs, fixed database filename, bounded sample Item IDs, and the completed prepare-close fact |
| `inputs.ndjson` | Complete original prefix bytes; synthetic bodies, never printed |
| `events.ndjson` | Durable typed initial `SourceEvent` per assistant; `null` per user |
| `append-event.json` | The single durable measurement event |
| `records.ndjson` | Actual Item records, body versions, and publication receipts; no bodies |
| `input-proof.json` | Actual file lengths/BLAKE3 fingerprints and corpus counts |
| `report.json` | Prepare timings, observations, checks, and outcome |

`info.json` is written only after explicit UI/client/Owner shutdown succeeds.
It contains no body text, credentials, source text, or absolute paths. Later
Apple/daemon work can read the actual IDs and open `owner.sqlite` using the
existing host API. Wait for the current driver process to finish successfully
before handing off the library; `owner_closed` records a past close, not a live
lock. The synthetic project registration contains its local absolute root, so
keep the library/project directory in place. Host and Apple execution are
separate product validation work, not validated by this example.

User records use `submit_input`'s canonical `input`/`text` IDs; `records.ndjson`
maps their fixture `input_id` to the actual Item ID. Assistant entries retain
their fixture entry IDs and tool-call IDs. Their text is split losslessly at a
UTF-8 boundary into `text-0`/`text-1` blocks. A tool entry uses the fixture text as
typed tool output, a synthetic tool name, and null input/result because the
corpus supplies neither. Assistant/tool status remains `Running`: this corpus
contains no model completion facts. Only the real immutable input submission
marks user records completed. No `Finish` event or receipt is fabricated.

## Measurements and assertions

Directory pages have a fixed 64-record limit (the UI's public maximum). Only
metadata and body headers are read during catalog scans. IDs/headers for all
records are checked, but catalog scans never explicitly fetch their bodies.
The driver retains at most four fixture bodies, opens at most one typed turn
reader at a time, and requests one entry per page. The current public reader
internally projects that entire **one turn**; this is not a claim of streaming
arbitrary body sizes without materialization.

`prepare` checks the complete returned typed body and actual durable receipt for
every created role record. `measure` checks the first/last user and assistant
bodies, complete typed entries and stable block IDs, every catalog Item/causal
record/header, stale cursor rejection, the page limit, changed-event conflicts,
sequence gaps, original event/append replay, and stable user command replay.
Only the append target's body header may change. Its final receipt is matched to
the actual final raw Loro batch after the previous body head.

| Stage name | Timing boundary |
| --- | --- |
| `freeze_input` | Full corpus validation, durable prefix and typed event preparation; no DB |
| `create_owner` | New Owner open/initialization |
| `create_project_conversation` | Public project registration and conversation creation |
| `create_turns` | Sequential creation/publication, complete returned-body assertions, and ID/receipt journal flush |
| `created_catalog` | Full metadata/header validation after creation |
| `verify_prepared_input` | Frozen-file checks and metadata/selected-input preparation, before SQLite open |
| `process_cold_owner_open` | Strict Owner open in a separate measure process |
| `process_cold_directory_first` | First bounded typed directory request after that open |
| `process_cold_body_first`, `process_cold_body_page` | First reader open/watch to ready first entry, then next-entry request |
| `warm_directory_first`, `warm_body_first`, `warm_body_page` | Repeat the same directory/body after the first read; a newly opened reader reuses the warmed database |
| `warm_directory_page` | Second directory page; present when `N > 64` |
| `single_turn_append` | Publication through typed watch observation; separate publication and observation durations included |
| `append_storage_observations` | Fetch actual new raw body batches; file lengths are sampled around publication/watch |
| `recovery_owner_open`, `recovery_catalog`, `recovery_body_*`, `recovery_receipt_replay` | Strict reopen of the original modified library, content/header checks and idempotent replay |
| `lifecycle` (20 records) | Each independent strict Owner open, catalog read/watch, typed body read/watch, explicit UI/client/Owner close |
| `*_close`, `closed_library` | Awaited close and public counters; final filesystem observation |

The first measure read is **process cold after Owner reopen**, not OS page-cache
cold. Creation is excluded by the separate process. There is no hidden warmup
or cache purge; the first cold read warms the repeat reads. Repeated lifecycle
opens are warm process operations, not 20 independent cold samples. The 30-second
reader/watch wait is a failure guard, not a latency acceptance threshold.

`single_turn_append` records actual UTF-8 append bytes and serialized typed event
bytes. `append_storage_observations.loro_update_bytes` sums actual raw history
bytes returned by `item_body_page`, with its fixed 32-batch page limit. SQL
observations are actual DB/WAL/SHM logical file lengths and signed differences
where both files exist. Missing sidecars have `present: false, bytes: null`;
their delta is null. WAL reuse/checkpoints mean file-length change is **not SQL
write I/O volume**. Network, process memory, and Loro in-memory allocation are
not inferred from these numbers.

Every lifecycle awaits final `Closed` and stream termination. Public
Owner/Client `calls`, `watches`, `buffered`, `sent`, `received`, `stale`, and
`closed` are read, not estimated. After final close the driver asserts
calls/watches/buffered are zero and closed is true. The sent/received/stale values
remain raw API counters, not SQL commit counts or network byte counts. UI reader
clients are private; their explicit close checks drain them internally. Runtime
task counts and database handle counts are unavailable and are not reported as
zero. A 20-cycle observation is not a long-term leak or mobile lifecycle result.

On an ordinary returned error, owned readers/views, the direct client and the
Owner are still closed; the original error wins and cleanup failures are
reported separately. No process exit bypasses this cleanup. Panics, forced
termination, disk failure, or an externally killed timeout cannot promise a
complete report or flush.

## JSON output

Each new output has `report.json` with these stable top-level keys:

```text
schema_version: 1
mode: "prepare" | "measure"
turns: integer
transport: "direct"
status: "passed" | "failed"
stages: [{ name: string, elapsed_ns: integer, observations: object }, ...]
checks: [string, ...]
limitations: object
error: null | string
cleanup_errors: [string, ...]
```

Repeated stage names preserve individual observations rather than aggregating
them. A successful stdout line contains only schema/mode/count/status and the
relative report filename. Errors go to stderr. The report records
`network_bytes: "not_measured"` and `transport: "direct"`; it makes no network,
real Codex, synchronization, rendered-frame, or Apple input latency claim.

Build from the Aster repository root with the existing lockfile and ordinary
stack. The fixed `aster-10000` corpus must be supplied separately; it is not
included in this repository.

```sh
export CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$PWD/target}"
: "${ASTER_SCALE_INPUT:?select the fixed aster-10000 corpus}"
mkdir -p .artifacts
cargo build --locked --release -p aster-runtime --example scale_conversations
"$CARGO_TARGET_DIR/release/examples/scale_conversations" prepare \
  --input-root "$ASTER_SCALE_INPUT" --output .artifacts/conversations-100-01 --turns 100
"$CARGO_TARGET_DIR/release/examples/scale_conversations" measure \
  --input-root .artifacts/conversations-100-01 --output .artifacts/conversations-100-01-report --turns 100
```

Use fresh prepare and report directories for each sample and retain failed runs.
For process CPU/RSS, wrap the already built binary with an external sampler,
separately for prepare and measure. No sampler is included here. Process rusage
includes input checks, warm reads and lifecycle verification; it is not per-stage
CPU/RSS. Keep builds outside sampling. Three independent libraries per size
support descriptive statistics only. Record source/lock/binary/input hashes,
exact argv, exit status, host conditions and tool versions with the results.
