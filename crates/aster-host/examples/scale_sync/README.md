# S17 native scale and lifecycle driver

This example uses the actual `Daemon` selected-source Publisher, an independent
`CloudServer` PostgreSQL store, and a third native Rust `Owner` with its own SQLite
store and `RouteSession::open_with_item_sync`. Both replication links use
authenticated TLS/Connect. Execution is explicitly absent; no Codex executable,
profile, subprocess, or external cloud service is started.

The PostgreSQL database may be supplied by the central queue's existing isolated
fixture. The example itself hosts the CloudServer TLS listener on numeric loopback
with a fresh certificate and bearer token. This is local server replication
evidence, not deployed-cloud, Apple, LAN discovery, route-failover, or rendering
acceptance. S18 must collect those product results separately.

## CLI and provisioning

```text
scale_sync --input-root PATH --output NEW_DIR --documents 1..1000 \
  (--postgres-url-env NAME | --postgres-url-file PRIVATE_FILE)
```

All options are required except the mutually exclusive choice of database source.
There is no implicit environment variable, inline URL option, timeout override,
cycle override, body-budget override, or automatic database reset. `--help` must
stand alone. Other unsupported/duplicate arguments fail.

The operator must provision a fresh, exclusively owned PostgreSQL **database for
each invocation**, including failed attempts. A new workspace name does not make
an existing database isolated. Before initialization, a SeaQuery-generated
read-only PostgreSQL catalog query rejects any relation outside system schemas;
the example never creates, drops, or clears a database. This preflight does not
lock out another process that provisions the same database afterward. The URL
must explicitly name a database. A URL file must be a regular non-symlink file
with no group/other permissions; its contents are limited to 8 KiB.

`NEW_DIR` must not exist, its parent must exist, and it must be outside the input
corpus. Creation uses mode 0700 and refuses existing files, directories, and
symlinks. Reports and copied inputs use 0600. SQLite files and source copies stay
there for diagnosis. The SQLite pairing tables contain ephemeral bearer material;
keep the entire output private and outside Git. TLS private keys and the temporary
URL copy live in a separate 0700 temporary directory until all close attempts
finish. Neither reports nor diagnostics print URLs, tokens, keys, source text,
arbitrary database errors, or source paths.

The input is the existing S17 corpus: `manifest.json`, `documents.ndjson`, and
`documents/*.md`. `--documents` takes the first N manifest entries, including the
first, exactly 1 MiB UTF-8 file even at N=1. The driver copies those files and
selects one explicit directory through the real Unix source-control client. This
keeps the existing 256-selection budget; Publisher still owns its normal bounded
scan batches. The input corpus is never modified or regenerated.

Actual copied bytes get BLAKE3 digests and exact UTF-8 byte comparisons at every
replica. Manifest SHA-256 values are recorded as **declared** values; this example
does not implement SHA-256 or claim to recompute them. The main queue must verify
the already frozen S17 manifest and per-file SHA-256 provenance before sampling.
The expected manifest SHA-256 is
`3ad0f45a79bab37d9c9ac6fd6a83cf1865b72cd2746ee5c3d45627a05df22a90`.

## What a successful run establishes

1. The source daemon first publishes locally with replication disabled. All
   selected paths map to unique stable source/Item IDs. Every complete text,
   independent body version, organization version, count, raw batch, and durable
   duplicate receipt is checked before that source proof is frozen.
2. The same daemon DB closes and reopens with the authenticated cloud route.
   The cloud reaches the exact organization/body versions and full bytes for
   every selected document. The consumer imports the same catalog while **all
   bodies remain NotLoaded and unselected**.
3. The consumer selects and prioritizes at most eight bodies at a time. Bounded
   header reads preserve order/cardinality; selected IDs are exactly the current
   window. Each window reaches full byte/hash/version/receipt agreement before
   moving on. Persisted body storage can grow to the full corpus; the limit is
   the active selection/priority window, not a promise about total storage/RSS.
4. The consumer closes with the first up-to-eight bodies still selected. Their
   source files, including the 1 MiB file, receive deterministic atomic updates.
   Publisher and cloud must finish the new versions while that peer stays closed.
   Consumer reopening reserves its route before restoring pairings. Before
   starting any route it must still have the old selection, versions, and complete
   old content hashes. Reconnecting must then catch up, preserving source and Item
   IDs. All changed **and unchanged** bodies are checked again.
5. Twenty additional cycles use the same consumer SQLite DB and identity. Each
   cycle opens a verified route, reads the persisted selected headers, opens and
   consumes an actual body watch, checks one selected body (rotating across the
   window), and explicitly closes while retaining the watch. The watch must end,
   the route must join and lose its current lease, and accessible Owner/Client
   guard counts must drain. These are bounded same-process open/read/watch/close
   cycles, not process-cold starts or a claim of long-term leak freedom.
6. Both hosts close and reopen their existing databases. Cloud uses the unchanged
   PostgreSQL validation path. Before every daemon/consumer open, including the
   first post-initialization open and all twenty cycles, a separate
   `Store::open_existing` validates the existing SQLite store without DDL or
   creating a missing file, then explicitly closes. Only after successful
   validation and close does the real host entry run. Cloud full-corpus persistence
   is checked while the daemon is still closed. Daemon full-corpus persistence is checked
   with its cloud route disabled, so the other peer cannot repair a missing body
   during that check. The daemon then reconnects to the cloud's new listener and
   the consumer verifies the current route/catalog. Final owned close outcomes
   determine the run result.

At fixed Weft `b5c62fe`, `Owner::open_existing` cannot reserve route pairings,
and `RouteSession` requires its configuration to match those reservations.
`Owner::open_with_route` and `Daemon::open` retain their actual SQLite bootstrap
path. The independent strict Store validation above does not change that path
or prove the complete host startup runs without DDL. It also does not extend
Weft's schema validation to private Aster schemas. The driver adds no compatibility,
migration, repair, or replacement host API.

## Receipts, timing, and counters

Watches and route `Connected` are never ACKs. First the destination must have the
exact full text/version and its own raw inventory must match the source's batch
IDs, lengths, and BLAKE3 digests. The audit only reimports raw bytes just read from
**that same destination**. Every returned receipt must be duplicate, durable and
applied, match the batch ID and destination-local sequence, and leave state/head/
version unchanged. The audit cannot fill in missing source batches. All raw page,
schema, contiguous local-sequence, count, and byte-budget checks remain in place.
Source and destination local sequence numbers are not assumed to be causal or
equal across replicas.

These are real public duplicate-import receipts; the original background
replication-loop ACKs are not exposed by `RouteSession`. The driver does not claim
to record those original ACKs. Strict Store validation followed by the actual
host reopen and full-content checks adds persistence evidence, with the SQLite
bootstrap limitation above retained.
Catalog identity/metadata and logical organization prefixes are checked separately
from body native version vectors.

`events.ndjson` is incrementally flushed. `summary.json` is written once after
cleanup; absent/failed summary is not a pass. `source_frozen`,
`durable_duplicate_receipts`, and `body_verified` identify every audited document
without including its text. A failed invocation retains partial evidence and
returns nonzero, and SIGINT/SIGTERM trigger owned cleanup. A force kill cannot
promise a final report. Cleanup attempts every owned host even after a failure.

Input/provenance preparation, schema initialization, local publication, route
reopening, header convergence, complete byte/receipt audits, offline writes, and
close costs have separate events. `sqlite_existing_validation` records the
independent strict open/validate result and duration, then the explicit close
result and duration. `sqlite_bootstrap_host_open` records the subsequent actual
consumer or daemon startup result and duration separately. Outer reopen and
lifecycle timers include both stages; they are not comparable to a single
`Owner::open_existing` call. Validation or close failure stops that host startup.
`*_headers_ready` excludes the subsequent
complete audit and is **not** the acceptance endpoint. Timers ending with a full
proof include its read/hash/duplicate-import overhead. `open` may already start
replication; the reported total from open and residual catch-up intervals make
that overlap explicit. Publication progress must advance within 15 seconds;
route admission uses 20 seconds; each body/organization convergence wait uses
40 seconds; close/watch waits use 10 seconds. These reuse the existing host
contract windows rather than extending them for the 1,000-document case.
Production route/RPC timeouts, sequence/identity fences, and budgets are unchanged.

Accessible `Owner.stats`/`Client.stats` calls/watches/closed fields are sampled
directly. They count public guards, **not** all runtime tasks or database handles.
`sent`, `received`, and `stale` count MessagePort messages; `buffered` counts port
response payload bytes. Those fields are identified as port counters, so their
zero values on this TLS path do not mean zero traffic. `Client::close()` on HTTP
does not support a server cleanup ACK and ordinarily returns false; the actual
CloudServer/Daemon close result is recorded separately. The hosts keep their
Owners private, so their Owner statistics are `not_measured` rather than fake zero.

`weft_core::diagnostics::snapshot()` gives process-wide operation attempts,
outcomes, in-flight values, and fixed latency buckets across all nodes, including
audit replays. No per-link attribution or durable ACK meaning is assigned.
Network bytes, SQL bytes, internal queue high-water, total tasks, database handle
count, Loro internal allocation bytes, OS-cache-cold behavior, and Apple visible
frames remain `not_measured`. Raw inventory lengths are actual serialized body
batch lengths, not wire traffic or internal allocation.

## Central queue commands

Only the main queue builds and runs this example. Integrate its source into the
same checkout used for the other S17 examples first; keep one target/cache owner.
The following workspace example uses the existing shared target. Adjust the
explicit target only if the main queue has already selected a different cache.
No command here was executed by the source-only worker.

```sh
cd $WORKSPACE/aster
CARGO_TARGET_DIR=$WORKSPACE/weft-demo/target CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo build --release --locked -p aster-host --features postgres --example scale_sync
```

After the central queue provisions and exports a fresh isolated URL as
`S17_SYNC_DATABASE_URL` (do not echo it), run the built binary. The parent output
directory `.artifacts/s17-sync-runs` must already exist. Nine documents exercise
the window boundary and still include the 1 MiB file and all twenty cycles:

```sh
$WORKSPACE/weft-demo/target/release/examples/scale_sync --input-root $WORKSPACE/.artifacts/product-fixtures/aster-10000 --output $WORKSPACE/.artifacts/s17-sync-runs/small-9 --documents 9 --postgres-url-env S17_SYNC_DATABASE_URL
```

Use another fresh database, newly supplied in the same explicitly named variable,
and a new output path for the 1,000-document run:

```sh
python3 $WORKSPACE/tools/perf_process.py --report $WORKSPACE/.artifacts/s17-sync-runs/full-1000-process.json --timeout 7200 -- $WORKSPACE/weft-demo/target/release/examples/scale_sync --input-root $WORKSPACE/.artifacts/product-fixtures/aster-10000 --output $WORKSPACE/.artifacts/s17-sync-runs/full-1000 --documents 1000 --postgres-url-env S17_SYNC_DATABASE_URL
```

The wrapper's total process ceiling is separate from, and does not increase, any
driver/product operation timeout. `wait4` CPU/RSS and 100 ms PID samples include
setup and verification in this process; they exclude the separate PostgreSQL
server and do not give a summed process-tree peak. Build time is outside sampling.
No thread-stack override is used. For a private URL file replace the final pair
of arguments with `--postgres-url-file /absolute/private/path/to/database-url`.

Main-queue acceptance must preserve the exact frozen source/lock/binary/input
hashes, source revision/dirty status, build/tool versions, actual argv and exit
code, host conditions, and the selected PostgreSQL fixture identity without its
URL. Runtime provenance embeds source and Cargo BLAKE3 hashes and hashes the
running executable. Confirm these agree with the central build; the baseline
revision label alone does not prove the runtime checkout is clean or unchanged.

The source-only handoff supplies a SHA-256 inventory and patch separately under
the worker's ignored `.artifacts/s17-sync`. Formatting/static inspection is not a
type check, successful run, or S17/S18 acceptance result.
