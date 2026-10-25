# Selected-file document scale driver

`scale_documents` is a native Unix example using the actual
`aster_core::publisher::{ProjectRepository, Publisher}` and a fresh SQLite
`weft_core::service::Owner`. It selects a copied directory, drives bounded
publication, and reads complete document bodies through
`Owner::storage` / `Store::item_body_get`. It does not directly import bodies,
mock publication, change production budgets, or start a transport or Codex.

This source-only delivery has only been formatted and inspected statically.
Compilation, correctness runs and performance collection belong to the central
queue. A successfully generated input corpus is not a successful product run.

## CLI

```text
scale_documents prepare --input-root PATH --output PATH --documents N
scale_documents measure --output PATH [--cycles N]
scale_documents run --input-root PATH --output PATH --documents N [--cycles N]
scale_documents --help
```

`--documents` is required for `prepare` and `run`, with range 1..1000. It selects
the first N records of `documents.ndjson`; the frozen corpus starts with the
1 MiB document, so the small run also checks the large-body path. `--cycles`
defaults to 20 and accepts 20..1000. Each invocation is one isolated sample.

`prepare` requires the existing input directory and an existing output parent.
The output directory itself must not exist. It must be separate from the input
tree. Only manifest-listed Markdown/text files are copied. Paths are restricted
to `documents/<filename>`, with no symlinks, traversal or control characters.
UTF-8, multibyte content, exact byte lengths, distinct full-document hashes,
the large input, and copy byte equality are checked. One shell-free invocation
of the installed `shasum -a 256` checks all copied files against the manifest's
SHA-256 values. No tool is installed and no Cargo dependency is added. BLAKE3,
already a dependency and the Publisher's content hash, identifies copied and
published content. Input bodies and paths never appear in the report.

`prepare` produces `sources/documents/` and `prepared.json`. `measure` takes only
that directory, exclusively creates `measure.started`, then creates
`owner.sqlite`. The marker is retained after success or failure, so rerunning
`measure` fails. Neither command resets or removes an existing output. Failed
copies, databases and reports remain available to the central runner. Use a new
directory for every attempt and every formal sample. Do not move or edit a
prepared directory between preparation and measurement.

`run` combines both commands for a small correctness run. Its prepare timing
remains separate. For formal process CPU/RSS sampling, run `prepare` first and
wrap only `measure`: otherwise the process sampler includes copying and the
waited-for checksum utility, despite the separate phase timings.

## Measurement and assertions

The driver records these boundaries in order:

| Phase | Timing boundary and assertions |
| --- | --- |
| `prepare` | Manifest validation, copy, byte/hash checks and prepared descriptor; excluded from publication timings. |
| `initial_open`, `create_project` | Actual Owner/Publisher open and repository project creation, separately timed. |
| `initial_publish` | Starts before `select(project, documents, Directory)`, ends when bounded publication reports `complete`. Exactly N changed bodies. |
| `initial_verify` | Every complete body equals the copied file, expected length and BLAKE3. Records independent body versions. |
| `rescan` | Starts before `request_reconcile`, ends at `complete`. Zero published bodies and zero observed body-edit attempts; source IDs, Item IDs and hashes unchanged. No full-body reads are issued by the driver in this phase. |
| `single_replace`, `single_update` | Replacement file write/fsync/atomic rename-over is separate. The first document retains its original nonrepeating multibyte payload and receives a fixed suffix. Publication must change exactly one existing Item. |
| `single_update_verify` | Every body is checked again. Only the replaced document's version/head may advance; all other complete body states must match. |
| `offline_close`, `offline_replace` | Publisher then Owner are explicitly closed before another atomic file replacement. The last document changes (the same document when N=1). |
| `offline_reopen`, `offline_catchup` | `Owner::open_existing` strictly reopens the same database. Node identity, database device/inode, project and selection must match. Reconciliation must change exactly one Item. |
| `offline_reopen_to_caught_up` | Broad interval including reopen, identity/catalog checks, catch-up and reporting; the narrower publication latency is `offline_catchup.elapsed_ns`. |
| `offline_verify`, `caught_up_close` | All bodies and versions checked and both owned components closed again. |
| `lifecycle_open`, `lifecycle_close`, `lifecycle_cycle` | At least 20 further strict opens of the same library. Each opens an Owner change watch, reads real body content, drops the watch, closes Publisher then Owner, and checks public counters. The first cycle checks every final body/version; subsequent cycles read the complete first/large body. |
| `final_reopen_verify` | The first lifecycle cycle verifies that all final versions survived the prior close and strict reopen. |

Publication starts with `next_batch` after requesting work; subsequent calls use
`reconcile_batch`. Every report must stay within public `SCAN_BATCH` (64), and
source projections are paged with public `SOURCE_PAGE` (128). Overflow and
watch-unavailability flags are observed and counted, not assumed false. The
driver permits at most 4,096 calls and 1,200 seconds per publication phase;
these are harness failure limits, not changes to production limits. Rejections,
timeouts, counter failures or failed assertions fail the run. An unavailable
filesystem watch is reported; explicit reconciliation can still complete. This
does not demonstrate notification delivery or a forced-overflow experiment.

`BatchReport.examined` counts traversal and sweep steps, not distinct documents.
`scan.published` sums real Publisher reports. The reported `changed` and
`unmodified` counts come from paginated before/after source hashes, while stable
source, selection, project and Item identities are compared independently.
Initial publication has no previous sources because its library is new.
Full-body readback and catalog checks are outside publication timers. Only one
body and its expected file bytes are retained at a time; source and version
projections are bounded by the requested document count.

## NDJSON contract

Stdout contains one JSON object per line. All records carry
`schema: "aster.scale_documents.v1"`, `event` and `phase`. Durations are integer
nanoseconds (`elapsed_ns`); there are no wall-clock timestamps embedded by the
driver. The central runner owns timestamps and source/binary provenance.

| `event` | Stable fields |
| --- | --- |
| `prepared` | `documents`, `elapsed_ns`, `input_bytes`, `largest_document_bytes`, `input_manifest_blake3`, `corpus_blake3`, `input_sha256_verified`, `copy_bytes_equal`, `distinct_multibyte_documents`. |
| `configuration` | `documents`, `cycles`, `budgets`, input hashes, local execution scope, `not_measured`. `profile` reports only whether debug assertions were compiled in; the runner records the actual build profile. |
| `phase` for the four publication phases | `elapsed_ns`, `catalog_check_ns`, `batches`, `changed`, `unmodified`, `scan`, `operations_delta`, `resources`, `identity_blake3`, exact timing scope strings. |
| `verification` | `elapsed_ns`, `documents`, `verified_body_bytes`, actual driver `body_reads`, byte/hash equality, `corpus_blake3`, `version_blake3`, whether previous versions were compared. |
| `close` | Actual close durations/results, optional `cycle`, `before_owner_close`, `after_owner_close`, `owner_handle_released`. Missing handles in a partial-open failure are `null`. |
| `lifecycle` | `cycle`, `elapsed_ns`, `read_ns`, `verified_documents`, watch creation/drop, strict identity check and successful close facts. |
| `summary` | `passed: true`, `documents`, `cycles`, `owner_publisher_close_pairs` (cycles + 2), final hashes, individually checked `assertions`, process operation totals, `not_measured`. Emitted only after every close succeeds. |
| `phase_failed` | Publication timing, partial actual `scan` and operation deltas when publication fails. It is not a passing phase. |

Other `phase` records contain the relevant open, file replacement, project or
broad catch-up timings shown above. A runner should select publication records
by both `event == "phase"` and the exact phase name, not aggregate every duration.

Diagnostics are NDJSON on stderr with `event: "failure"`, the first failing
`phase`, `error.category`, optional fixed `error.code`, and later `error.cleanup`
failures. No API error messages, file bodies, credentials or arbitrary input
strings are printed. Exit is nonzero on failure. Every acquired Publisher and
Owner is explicitly closed on the ordinary error path even if the earlier
close fails. No `process::exit` bypasses cleanup. Process kill, panic and a
central sampler's forced timeout cannot promise completed cleanup.

Public Owner statistics retain their exact names: `calls`, `watches`,
`buffered`, `sent`, `received`, `stale`, `closed`, plus
`owner_lifetime_cancelled`. Every successful close requires calls/watches/
buffered to be zero, closed/cancelled to be true, and the driver's final Owner
reference to be released. These are the API's actual counters, not SQL commit,
body-read, filesystem-watch, database-handle or network-byte counts. In
particular, `Owner::changes` returns a watch receiver without incrementing the
`Stats.watches` guard counter; its scope/drop is recorded separately.

`operations_delta` uses only the existing public five-operation diagnostics
snapshot. Started/succeeded/failed/interrupted and latency buckets are deltas;
`in_flight` is an end gauge. These are attempts, not durable acknowledgements.
Body equality and persisted versions establish the readback assertions. The
stationary body's total RPC/read count is explicitly `not_measured` because
the API does not expose such a counter; a zero edit delta must not be relabeled
as zero RPC traffic.

Unavailable metrics appear under `not_measured` with reasons: SQL/Loro/network
bytes, Publisher queue/task/watcher occupancy, database handles, body cache,
in-driver CPU/RSS, PG, Apple rendering, multi-endpoint sync and OS-cold cache.
Configured capacities are not measured queue peaks. Short lifecycle results
cannot establish long-term absence of leaks.

## Build and run

Run from the Aster repository root. Supply the fixed `aster-10000` corpus
separately as `ASTER_SCALE_INPUT`; it is not included in this repository. Build
once, then run the release binary without concurrent compilation or sampling.

```sh
export CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$PWD/target}"
: "${ASTER_SCALE_INPUT:?select the fixed aster-10000 corpus}"
mkdir -p .artifacts
cargo build --locked --release -p aster-runtime --example scale_documents

"$CARGO_TARGET_DIR/release/examples/scale_documents" run \
  --input-root "$ASTER_SCALE_INPUT" \
  --output .artifacts/documents-small-01 --documents 3 --cycles 20

"$CARGO_TARGET_DIR/release/examples/scale_documents" prepare \
  --input-root "$ASTER_SCALE_INPUT" \
  --output .artifacts/documents-1000-01 --documents 1000

"$CARGO_TARGET_DIR/release/examples/scale_documents" measure \
  --output .artifacts/documents-1000-01 --cycles 20 \
  > .artifacts/documents-1000-01.ndjson \
  2> .artifacts/documents-1000-01.stderr.ndjson
```

For process CPU/RSS, wrap only the built `measure` invocation with an external
sampler. No process sampler is shipped here. Record its clock, sample interval,
child-process scope and timeout independently of the driver's operation windows.
Do not describe internal elapsed times as process CPU or memory measurements.

Repeat preparation and measurement with fresh output suffixes; never reuse a
measured directory. Capture prepare output separately and retain failed reports.
Use the default stack; do not tune `RUST_MIN_STACK`. Process reopen leaves OS
caches intact. Three independent samples support descriptive statistics, not
reliable tail latency or an invented speedup over an unavailable baseline.

Record source revision/dirty state, source/lock/input/binary hashes, tool versions,
argv, timestamps and exit status with each sample. A changed input invalidates
comparisons that assume identical inputs. A successful corpus preparation is not
a successful publication or product run.
