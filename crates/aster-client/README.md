# Aster portable clients

`aster-client` owns the typed Rust document catalog and private source-control Connect protocol. It does not depend on `aster-host`, PostgreSQL, Publisher/notify, or the Codex adapter. The existing Weft client provides direct, Unix, HTTP/TLS and routed transport; there is no JavaScript business RPC.

`DaemonClient::connect_ipc(path: &str, workspace: String).await` probes the real service before returning. `platform_client()` clones the same Weft Client and cancellation lifetime. `info()` is the initial identity; `describe().await` performs a new probe and rejects a changed workspace or database node. A changed node requires reopening the product library. `catalog()` borrows that client. `close().await` is idempotent, cancels and drains local calls/watches, and retains the result. Unix HTTP does not provide a remote cleanup ACK; closing a client does not shut down the daemon.

`DocumentCatalog::new(client, workspace)` works against either the daemon or an iOS-local Weft Owner. It reads replicated selected-source publisher Item metadata, never a local project root:

- `projects(after, limit)` returns `Page<ProjectRef>`.
- `sources(project_item_id, after, limit)` returns `Page<SourceDTO>`, including retained missing/deselected history. Incomplete publication metadata is omitted until a later invalidation.
- `project_from_item` and `source_from_item` are the common typed projection helpers.
- `resolve_document_link(item_id, relative_href)` returns an existing, selected Document `ItemBodyKey` in the same project. It does not fetch a URL or open a filesystem path. Traversal is bounded by platform graph budgets and reads one bounded page at a time.
- `watch()` is the existing organization stream. `limit` must be 1–128. Filtering may yield an empty page with a next cursor; follow it until `None`. Restart pagination after invalidation. Queries are live views, not a transaction spanning pages.

Projects require Metadata content with `weft:directory` and `aster:project` types;
published documents require Text content with `aster:published_document`.
Project/source pages use formal `QueryItems` over `weft:directory_entry` and
business types. Source project/node property filters also run in SQL before the
page limit. Each `ItemQuery` carries a canonical `ItemPredicate::Filter` and an
empty ordered key list, retaining root identity order and source edge order.
Query cursors bind the whole canonical query; rebuild clients and hosts together
and restart pagination when adopting the query interface or after invalidation.
Incomplete publication metadata may still produce an empty page;
unrelated types no longer consume these page limits. Relative-link parent walks
retain the platform's explicit directory view and bounded continuation contract.

Private IPC control methods are `register_project(command_id, title, root)`, `select(project_id, relative_path, kind)`, `deselect(selection_id)`, `selections()` and `local_sources(project_id, after, limit)`. A project registration selects no files. Register retries must preserve the command ID and exact payload. Selecting/deselecting uses Publisher's persistent selection identity. Source metadata never exposes the absolute root. `local_sources` includes failures before a Document exists; these are absent from the replicated catalog. `source_changes()` emits coalesced `SourceChange { revision }` invalidations, initially zero for each subscription. It is not a durable receipt or a publication-success signal.

`select_body(item_id).await` selects an existing published document on this daemon's
local Owner through the private `SourceControl.SelectBody` RPC. The request contains
only workspace and Item ID. The daemon validates the stored `SourceDTO` before
persisting selection through its bounded owned control queue; disconnecting the
caller does not abandon admitted work. It never creates or writes document text,
registers a filesystem source, or acknowledges that synchronization has completed.
Selection persists after reader close, matching mobile `open_selected` semantics.
The generic Item router still rejects body selection and forwarding; this capability
is absent on LAN/cloud listeners. Catalyst's product `open_document` selects through
this private operation before opening its existing observation session.

`can_manage_project(&ProjectRef)` compares the project's execution node with the
original IPC handshake node and is false after client close. The FFI exposes the
same read-only capability as `AsterDaemonControl.can_manage_project(LibraryProject)`.
It is a presentation hint, not authorization: local source RPCs still enforce
ownership. A replicated project remains readable without local roots. Apple loads
local source statuses and publication controls only for the current local project;
registering a new local project remains available independently of that selection.

The `aster-ffi` `daemon_reader` contract uses a real local TLS Publisher peer, a
fresh independent SQLite daemon, private UDS and product FFI. The original sync
workers deliver the complete body; the test also checks rejection without selection
changes, retained versions and offline reopen after closing both hosts. This local
contract is not deployed PostgreSQL/cloud or rendered Apple UI evidence.

Streams are single subscriptions and report real transport errors. The product library owns bounded retry/re-subscription and must probe `describe()` before reopening an IPC watch. Neither this client nor the transport layer retries product mutations. Apple security-scoped bookmarks stay in the Apple host; this protocol neither transfers them nor claims to transfer sandbox authorization. The daemon verifies its own filesystem access and returns an explicit failure if unavailable.

The source-control router is only mounted on a private Unix socket in a same-user `0700` directory, with socket mode `0600`. It accepts no forwarding headers. LAN/cloud routers expose the existing authenticated Weft Item/peer/relay services and contain no source-control registration. Mobile product objects expose read-only document operations even though trusted Rust host composition can use the complete Weft Client.

## Execution client (typed execution client)

`execution::command` is the single canonical execution owner command implementation. The
native runtime re-exports it; both transports retain the same empty context,
serialized payload and Weft identity digest. Protocol data comes from the portable
`aster-codex-protocol`, without a native adapter dependency.

`ExecutionClient::direct(Arc<dyn ExecutionBackend>)` borrows the real owner handle.
`ExecutionClient::connect(Client, workspace, node)` uses the existing authenticated
Weft connection; call `describe().await` before exposing that capability. Every RPC
is bound to that owner scope. A document-only server fails the probe rather than
claiming execution availability. The client borrows the supplied connection and
never shuts down its owner or retries a mutation automatically.

`accept`, `withdraw`, `query`, `page`, `requests`, `reconcile` and `changes` map to
the existing execution owner operations. Pages are at most 64 small receipts and omit payloads.
Request responses retain complete typed canonical content and tokens; the wire
uses canonical serialized bytes, not another command implementation or a lossy
text bridge. Live requests are capped at 128/16 MiB and individual content at
4 MiB; Connect responses allow 24 MiB including JSON/base64 overhead. Unary calls
and initial watch establishment have a 30-second ceiling. Timed-out mutation
observers do not cancel already accepted execution owner work. `changes` coalesces revision
invalidation and owner close/failure facts, not an event history.

The production native registration is
`aster_runtime::execution_service::ExecutionService::new(handle).register(router)`.
Host execution integration mounts it on authorized host endpoints; this client adds no server, queue,
FFI business RPC or PostgreSQL feature. Typed execution client tests and generation commands are
listed in [`aster-ui`](../aster-ui/README.md); they have not been run in this worktree.

## Durable daemon commands

`durable::DaemonCommands::open(DaemonClient)` verifies the original Unix identity
and borrows that same connection. The daemon exposes `DurableCommands` only on
its private Unix listener, with exact workspace/node scope and no forwarding.
`prepare` carries the existing bounded `Preparation`; `control` accepts only
interrupt/approval/input commands using the canonical execution envelope.
Query/page return the original OutboxEntry facts, and watch returns a bounded
complete observation. No method retries mutations, creates a replica, or stores
a second queue. Approval/input response text remains excluded from durable SQL.
A lost admission result is resolved by querying its original command ID.

`receipts(after, limit)` and explicit `reconcile(conversation_id)` reuse
`ExecutionClient` on that same Unix connection, scope and cancellation lifetime.
Both recheck the original daemon identity. The owner page includes commands
accepted from mobile/LAN/cloud even when no daemon outbox row exists; its cursor
is independent of the outbox cursor. Reconciliation reads/resumes the owner's
registered thread and never resubmits an unknown command. These calls add no RPC
service or protocol; the existing ExecutionControl bounds and authorization apply.
