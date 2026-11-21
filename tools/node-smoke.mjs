// Real Node N-API smoke test for aster-ffi: open SQLite mobile library, persist durable command, close, and reopen.
import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';

const [entryPath] = process.argv.slice(2);
assert(entryPath, 'usage: node tools/node-smoke.mjs <BINDINGS_ENTRY>');

const { aster_ffi: api, close: closeBindings } = await import(pathToFileURL(entryPath).href);
const directory = await mkdtemp(join(tmpdir(), 'aster-node-smoke-'));
const workspaceId = 'aster-node-smoke';
const databaseUrl = `sqlite://${join(directory, 'mobile.db')}?mode=rwc`;
const configPath = join(directory, 'connection.json');
const commandId = 'aster-smoke-task-1';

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
  const first = await api.AsterLibrary.openMobile(databaseUrl, workspaceId, configPath);
  let firstView;
  let firstActions;
  try {
    const projects = await first.projects('', 10);
    assert.deepEqual(projects.entries, []);
    firstView = first.conversations();
    firstActions = await firstView.durableCommands();
    const created = await firstActions.createTask(commandId, 'Smoke Task', 'project', null);
    assert.equal(created.commandId, commandId);
  } finally {
    firstActions?.dispose();
    firstView?.dispose();
    await first.close();
    first.dispose();
  }

  const reopened = await api.AsterLibrary.openMobile(databaseUrl, workspaceId, configPath);
  let secondView;
  let secondActions;
  try {
    secondView = reopened.conversations();
    secondActions = await secondView.durableCommands();
    const recovered = await secondActions.query(commandId);
    assert(recovered && recovered.commandId === commandId, 'persisted durable command missing after reopen');
  } finally {
    secondActions?.dispose();
    secondView?.dispose();
    await reopened.close();
    reopened.dispose();
  }

  console.log(JSON.stringify({
    status: 'passed',
    product: 'aster-ffi',
    persistent: true,
    commandId,
  }));
} finally {
  await closeBindings();
  await rm(directory, { recursive: true, force: true });
}
