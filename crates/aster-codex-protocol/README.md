# Aster Codex protocol data

This portable crate is the single source of the typed 0.142.5 protocol and
notification data previously defined by `aster-codex::protocol`. Its dependencies
are serde, serde_json and uuid. It has no process, network, storage or Tokio
dependency. Unmodeled fields retain their original `serde_json::Value` data.

The native adapter re-exports these definitions and retains notification decoding
errors, process handling and request dispatch. `Generation`, `TurnTarget` and the
complete `ServerRequestToken` identify actual adapter facts; constructing a token
does not grant authority. The native adapter still checks the live generation,
request ID kind, thread, turn, item and ordinal before sending a response.

The canonical execution owner command implementation lives in
`aster-client::execution::command`; `aster-runtime::command` re-exports it.
This extraction does not change command encoding, digest, queue or receipt
semantics. The existing Codex adapter/execution owner tests remain migration regressions. New typed execution client
wire contracts have been written but have not been run in this worktree.
