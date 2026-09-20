# Aster Runtime

Native composition crate for the S09 execution owner. It depends on the shared
`aster-core` domain and the native `aster-codex` adapter. `aster-core` has no
dependency on either native crate and remains usable on WASM.

The current module is `aster_runtime::codex_events`. It converts actual adapter
events into typed `aster_core::conversation::SourceEvent` values. It preserves
stable entry/block identities, reasoning part indexes, separate tool call/result
entries, structured tool data, incremental text, and terminal turn facts. It does
not start processes, persist a queue, dispatch execution, or implement recovery;
S09 composes those responsibilities around this module.

## Durable publication contract

1. The execution owner assigns a consecutive sequence for the target role record
   and calls `codex_events::normalize_event` with that record's current projection.
   Adapter delivery sequence is scoped to a process generation and may have gaps
   for unrelated events; it is not the role record's durable sequence.
2. Before publishing, S09 durably stores the returned **typed `SourceEvent`** and
   its assigned sequence as the publication intent. A `None` result does not
   allocate a body event; requests, retry errors, and lifecycle events still need
   the execution owner's handling.
3. After that durable commit, publish the stored event through
   `Conversations::publish_events`. It drains bounded commands. Each command
   commits its content changes and publication cursor together; only the final
   command writes that event's receipt and advances the record sequence. Each
   Weft body mutation owns its transaction; do not nest it inside the intent
   transaction.
4. After interruption, restart, or an ambiguous publication result, reload and
   replay the same stored `SourceEvent`, including its ID, sequence, and changes.
   **Do not re-normalize the old adapter event against a newer projection.**
   Normalization can depend on already observed blocks; the saved normalized
   event is the replay unit. Exact duplicates remain idempotent, changed contents
conflict, and sequence gaps require the owner to replay missing durable events.

Owners that schedule one write per wakeup can call `prepare_events` directly.
`PreparedEvents::has_more` means the same durable batch must be prepared again
against the acknowledged snapshot. Each command contains at most 256 mutations
and processes at most 32 changes or unfinished-entry seals. These are command
bounds, not turn-size limits: the turn still supports 1,024 entries and 128 blocks
per entry. `applied_events` counts only events completed by that command. An
in-flight event is bound to its original ID, sequence and digest; changed payloads
or a different new event conflict. Prior exact duplicates remain harmless.

`TurnContent::Preparing` covers initialization, an incomplete raw publication
prefix, and a partially published event. A `publication_ready` Bool brackets each
command; the body also retains a small typed `pending_event` cursor between
commands. Neither field stores the source payload or an execution queue. Remote
Weft `Ready` with `pending == 0` only means the received CRDT dependencies have
applied, not that the closing Aster marker has arrived. Unknown schema versions,
unknown root fields and invalid completed schemas still fail explicitly. Entry
pages expose no partial terminal projection while publication is preparing.

`source_entry_id` remains stable across adapter process generations. Source event
IDs retain the adapter generation and delivery sequence. Neither identity is an
exactly-once guarantee for external Codex execution.

Tool data remains a Map/List/Text tree. Objects have an explicit `object` wrapper;
non-integer JSON numbers have a `number` Text wrapper so they remain lossless and
distinct from user objects with a field named `number`. No transcript or tool
payload is encoded as a single JSON string in a body Text or Item property.

`turn/plan/updated` arrives through the adapter's `Notification::Other` and becomes
one stable turn-level entry with a `BlockContent::PlanSteps` block. Its explanation,
ordered `PlanStep` values and `Pending` / `InProgress` / `Completed` statuses remain
typed Map/List/Text data. Subsequent updates reconcile that same entry. Streamed
`item/plan/delta` prose still uses `BlockContent::Plan`. Ending or cancelling the
turn seals the entry lifecycle without inventing completed plan steps.

## Integration and validation

The workspace manifests resolve one published Weft revision from the root
Cargo.toml. `aster-runtime` is a workspace member alongside `aster-core`,
`aster-codex` and `aster-ffi`; the root lockfile covers all of them. The native
adapter is the actual `aster-codex` crate, with no machine-specific Cargo patches.

From the integrated Aster repository, run the relevant checks in the centralized
build queue:

```sh
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked -p aster-core --test conversation
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked -p aster-runtime --test codex_events
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo check --locked -p aster-core --target wasm32-unknown-unknown
```

The eleven core contract tests use only `SourceEvent`. The five runtime tests use
the real S06 event types and synthetic SQLite data, retaining normalization,
replay, terminal, reasoning, tool-result, and structured-number assertions. Central validation passed all eleven core contracts, five runtime contracts,
strict Clippy and the core WASM check. Full execution-owner and remote product
behavior remain separate S09/S16 work.

The selected review fixes add these exact regression tests:

- Core: `bounded_terminal_publication_resumes_exact_event_after_reopen` covers 64
  entries, a 128-block entry, a partial write, duplicate commands, conflicting
  replays, reopening SQLite, unchanged partial text, and fixed terminal receipts.
- Core: `ready_raw_prefixes_remain_preparing_until_the_publication_marker_arrives`
  imports real 3 MiB initialization/update commands one raw piece at a time and
  checks `Ready` / zero pending against Preparing and unsupported schemas.
- Runtime: `actual_turn_plan_updates_preserve_steps_statuses_and_separate_streamed_prose`
  covers real plan notifications, step updates, replay and final typed readback.
- Runtime: `thirty_two_actual_file_changes_cancel_all_sixty_four_entries_with_bounded_replay`
  retains the actual 32-file-change cancellation contract and all 64 entries.

Validation backlog outside the selected fixes: fault-injection coverage between
organization commit and initial body publication, and invalid-cause rejection
coverage. These remain follow-ups, not claims of completed validation.
