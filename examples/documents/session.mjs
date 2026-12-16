// Both hosts run the same generated Aster API. Only Rust owns the document and its saves.
const workspace = 'aster-document-example';
const title = 'Shared field notes';
const text = 'A second session recorded a new observation.';

function check(condition, message) {
  if (!condition) throw new Error(message);
}

async function until(stream, matches) {
  for (;;) {
    const { value, done } = await stream.next();
    check(!done, 'Document ended before the expected state');
    if (value.error) throw new Error(value.error.code);
    if (matches(value)) return value;
    check(value.phase !== 'Closed', 'Document closed early');
  }
}

export async function exercise(api, platform, databaseUrl, reopen, render) {
  await using scope = new AsyncDisposableStack();
  scope.defer(() => platform.close());
  const store = await api.AsterLocalStore.open(databaseUrl, workspace);
  scope.defer(() => platform.releaseReference(store));
  scope.defer(() => store.close());

  const { identity, receipt } = await store.createDocument('create-notes', title);
  check(receipt.applied && receipt.durable && receipt.duplicate === reopen,
    'Expected a fresh creation followed by a durable duplicate');
  const report = {
    itemId: identity.itemId, creation: receipt.batchId, creationSequence: String(receipt.sequence),
    duplicate: receipt.duplicate, drained: 0,
  };

  async function openSession() {
    const session = await store.openDocument(identity.itemId);
    scope.defer(() => platform.releaseReference(session));
    let changes;
    scope.defer(async () => {
      try {
        await session.close();
        if (changes) {
          await until(changes, state => state.phase === 'Closed');
          check((await changes.next()).done, 'Expected EOF after Closed');
          report.drained++;
        }
      } finally {
        await changes?.cancel();
      }
    });
    changes = session.states();
    const first = await until(changes, () => true);
    const ready = state => state.phase === 'Ready' && state.body?.availability === 'Ready';
    const initial = ready(first) ? first : await until(changes, ready);
    check(initial.identity.itemId === identity.itemId && initial.identity.workspaceId === workspace
      && initial.metadata?.title === title && initial.body.selected, 'Wrong document opened');
    return { session, changes, first, initial };
  }

  const reader = await openSession();
  render(reader.initial);
  report.first = reader.first.phase;
  report.readySequence = String(reader.initial.sequence);
  check(reader.initial.body.text === (reopen ? text : ''), 'Unexpected initial text');

  if (!reopen) {
    const retired = reader.session.states();
    try {
      check(!(await retired.next()).done, 'Second subscription ended early');
    } finally {
      await retired.cancel();
    }
    report.cancelled = (await retired.next()).done;
    check(report.cancelled, 'Cancelled subscription remained open');

    const writer = await openSession();
    const saved = await writer.session.saveBody('write-note', writer.initial.body.version, text);
    check(saved.applied && saved.durable && !saved.duplicate, 'Expected one durable save');
    const updated = await until(reader.changes, state => state.body?.text === text);
    check(updated.sequence > reader.initial.sequence && updated.identity.itemId === identity.itemId
      && updated.bodySave.outcome === 'Idle' && updated.bodySave.receipt === null,
      'Reader must observe an external edit without owning its command');
    render(updated);
    report.save = saved.batchId;
    report.externalSequence = String(updated.sequence);
  }
  await scope.disposeAsync();
  return report;
}
