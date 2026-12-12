// Real Node N-API smoke test for aster-ffi: open SQLite mobile library, persist durable command, close, and reopen.
import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';

const [entryPath] = process.argv.slice(2);
assert(entryPath, 'usage: node tools/node-smoke.mjs <BINDINGS_ENTRY>');

const entry = pathToFileURL(entryPath);
const { aster_ffi: api, UniffiError } = await import(entry.href);
const { close, releaseReference } = await import(new URL('./platform.js', entry).href);
const directory = await mkdtemp(join(tmpdir(), 'aster-node-smoke-'));
const workspaceId = 'aster-node-smoke';
const databaseUrl = `sqlite://${join(directory, 'mobile.db')}?mode=rwc`;
const configPath = join(directory, 'connection.json');
const commandId = 'aster-smoke-task-1';

function closed(error) {
  assert(error instanceof api.AsterError);
  assert.equal(error.errorName, 'AsterError');
  assert.equal(error.variant, 'Failure');
  assert.equal(error.data.code, 'Closed');
  assert.equal(error.data.errorId.length, 36);
  return true;
}

function cancelled(error) {
  return error instanceof UniffiError && error.errorName === 'UniffiCancelled';
}

async function withCommands(operation) {
  const library = await api.AsterLibrary.openMobile(databaseUrl, workspaceId, configPath);
  let view;
  let actions;
  try {
    view = library.conversations();
    actions = await view.durableCommands();
    return await operation(library, view, actions);
  } finally {
    // Business close preserves Rust's final snapshot and errors until reference release.
    const failures = [];
    for (const handle of [actions, view, library]) {
      if (!handle) continue;
      try { await handle.close(); }
      catch (error) { failures.push(error); }
      finally { releaseReference(handle); }
    }
    if (failures.length) throw new AggregateError(failures, 'Aster cleanup failed');
  }
}

await writeFile(
  configPath,
  JSON.stringify({
    workspace_id: workspaceId,
    lan: {
      node_id: 'offline-mac',
      origin: 'http://127.0.0.1:9',
      trusted_cert_pem: '',
      bearer_token: 'a'.repeat(32),
      ssh_loopback: true,
    },
    cloud: null,
  }),
  { mode: 0o600 },
);

try {
  const original = await withCommands(async (library, view, actions) => {
    assert.deepEqual((await library.projects('', 10)).entries, []);
    const states = actions.watch();
    try {
      assert.equal((await states.next()).value.closed, false);
      const retired = actions.watch();
      await Promise.all([assert.rejects(retired.next(), cancelled), retired.cancel(), retired.cancel()]);
      assert.equal((await retired.next()).done, true);
      await assert.rejects(actions.query(commandId, { signal: AbortSignal.abort() }), cancelled);
      const created = await actions.createTask(commandId, 'Smoke Task', 'project', null);
      assert.equal(created.commandId, commandId);
      assert.equal(created.owner, null);
      let prepared;
      do {
        const state = await states.next();
        assert.equal(state.value.closed, false);
        assert.equal(state.value.failure, null);
        prepared = await actions.query(commandId);
      } while (prepared.payload === 'Preparing');
      assert.equal(prepared.payload, 'Retained');
      assert(prepared.digest instanceof Uint8Array && prepared.digest.byteLength > 0);
      assert.equal(prepared.owner, null);
      await Promise.all([actions.close(), actions.close()]);
      const terminal = await states.next();
      assert.equal(terminal.value.closed, true);
      assert.equal(terminal.value.live, null);
      assert.equal((await states.next()).done, true);
      assert.equal(actions.snapshot().closed, true);
      await assert.rejects(actions.query(commandId), closed);
      await Promise.all([
        assert.rejects(view.close({ signal: AbortSignal.abort() }), cancelled),
        view.close(),
      ]);
      await assert.rejects(view.page('', 1), closed);
      await library.close();
      assert.throws(() => library.conversations(), closed);
      return prepared;
    } finally {
      await states.cancel();
    }
  });

  await withCommands(async (_library, _view, actions) => {
    const recovered = await actions.query(commandId);
    assert.equal(recovered.commandId, commandId);
    assert.equal(recovered.sequence, original.sequence);
    assert.equal(recovered.conversationId, original.conversationId);
    assert.deepEqual(recovered.digest, original.digest);
    assert.equal(recovered.owner, null);
  });

  await close();
  console.log(JSON.stringify({
    status: 'passed',
    product: 'aster-ffi',
    persistent: true,
    typedClosed: true,
    isolatedCancellation: true,
    terminalSnapshot: true,
    commandId,
  }));
} finally {
  try { await close(); }
  finally { await rm(directory, { recursive: true, force: true }); }
}
