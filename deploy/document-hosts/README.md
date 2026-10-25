# Independent document-host deployment candidate

These files are configuration candidates, not a deployed or verified service. The current operator-provided target is an existing small Debian 12 cloud instance. SSH authentication and the actual architecture have not yet been verified. No IAM role, firewall, existing D10 service, certificate, pairing, database or volume is changed by this directory. Deployment and the public TLS route belong to the parent integration task.

Keep Aster's binary/configuration/state and PostgreSQL database separate from existing services. The example uses an unprivileged account, an authenticated loopback Connect listener on `127.0.0.1:8793`, and an independently provisioned PostgreSQL instance on `127.0.0.1:5544`. Confirm both ports and available disk/memory before adopting them. An existing public TLS proxy can route a dedicated hostname to the loopback listener while preserving the Authorization header. Do not rebind or replace an existing port 443 service. Without a proxy, use the server's explicit `tls` access variant instead of making loopback HTTP public.

Provision PostgreSQL's current layout explicitly with `aster-server --config SERVER_JSON --initialize`; normal startup only validates it. The private database URL file contains the actual Aster database credential. The token file contains the out-of-band paired bearer token, not an example password. Both should be readable only by the chosen service user. PG authentication remains independently configured by the operator. The PG example reserves room for Weft's eight-connection pool plus its change listener and maintenance connections. It leaves most of a 2 GiB instance outside shared buffers; these values still require validation under the real co-located load. Logging disables statement/parameter output. No global cleanup or existing-data migration is provided.

`aster-server` uses two Tokio workers. Its logs use host logging's bounded persistent output (1,024 queued records, 8 KiB per record, 20 MiB active file plus four histories). Keep that directory separate from PG and existing product logs. The service sample manages only Aster and invokes no `--initialize` on restart. Database provisioning, TLS renewal, binary hash verification and controlled first initialization remain explicit operator actions.

After startup, record the actual `ASTER_NODE` and `ASTER_CLOUD` values plus binary/source hashes. A successful systemd process state, TCP connect or console health indicator is not document-sync evidence. Use a real authenticated Weft peer identity query, then publish a selected document over daemon IPC, wait for both organization and body on the independent cloud DB, stop the daemon, and read the same body remotely. The isolated PG contract in `aster-host/tests/cloud_contracts.rs` prepares this sequence; the actual network/Apple run is separate.

For daemon LAN TLS, `lan` is an object with `listen` and `access: { "kind": "tls", "certificate_file": "...", "private_key_file": "...", "token_file": "..." }`. For outbound cloud, `cloud` is `{ "origin": "https://configured-host", "node_id": "ACTUAL_CLOUD_NODE", "trusted_certificate_file": null, "token_file": "PRIVATE_FILE", "ssh_loopback": false }`. A null trust file uses the Weft client's native CA roots; a private CA requires its explicit PEM file. The cloud node is distinct from the Mac execution node. A copied bookmark never grants daemon access to a selected root.

For the central simulator fixture, initialize and run the real daemon, then invoke the compiled publication example with explicitly chosen paths:

```sh
aster-daemon --config DAEMON_JSON --initialize
aster-daemon --config DAEMON_JSON
publish_source SOCKET WORKSPACE COMMAND_ID ROOT RELATIVE_FILE TITLE
```

The example is `crates/aster-host/examples/publish_source.rs`. Build it centrally with `CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo build --locked -p aster-host --example publish_source`; the executable is in the central target's `debug/examples` directory. It calls `DaemonClient`, selects exactly one file, waits for real publication and prints project/document/source identities. It fails for inaccessible/binary/unpublished input. It never edits a database or source file, creates a fake document or replays an execution command. The Apple run consumes that real library through its configured IPC/LAN/cloud route.

