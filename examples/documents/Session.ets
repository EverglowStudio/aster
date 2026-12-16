import {
  AsterDocumentSession, AsterLocalStore, CreatedDocument, DocumentState, UniFfiStream, aster_ffi
} from 'aster-documents'
import { close, releaseReference } from 'aster-documents/platform'

const WORKSPACE = 'aster-document-example'
const TITLE = 'Shared field notes'
const TEXT = 'A second session recorded a new observation.'

type Changes = UniFfiStream<DocumentState>

async function until(changes: Changes, matches: (state: DocumentState) => boolean): Promise<DocumentState> {
  while (true) {
    const step = await changes.next()
    if (step.kind === 'error') throw step.error
    if (step.kind === 'done') throw new Error('Document ended early')
    const state = step.value
    if (state.error !== null) throw new Error(state.error.code)
    if (matches(state)) return state
    if (state.phase.tag === 'Closed') throw new Error('Document closed early')
  }
}

function ready(state: DocumentState): boolean {
  return state.phase.tag === 'Ready' && state.body?.availability.tag === 'Ready'
}

async function observe(store: AsterLocalStore, item: string,
  read: (session: AsterDocumentSession, changes: Changes, initial: DocumentState) => Promise<void>): Promise<string> {
  const session = await store.openDocument(item)
  let changes: Changes | null = null
  try {
    changes = session.states()
    const first = await until(changes, () => true)
    const initial = ready(first) ? first : await until(changes, ready)
    if (initial.identity.itemId !== item || initial.identity.workspaceId !== WORKSPACE ||
      initial.metadata?.title !== TITLE || !initial.body?.selected) throw new Error('Wrong document')
    await read(session, changes, initial)
    return first.phase.tag
  } finally {
    try {
      await session.close()
      if (changes !== null) {
        await until(changes, (state: DocumentState) => state.phase.tag === 'Closed')
        if ((await changes.next()).kind !== 'done') throw new Error('Expected EOF after Closed')
      }
    } finally {
      try { await changes?.cancel() } finally { releaseReference(session) }
    }
  }
}

async function exercise(database: string, original: CreatedDocument | null, report: string[]): Promise<CreatedDocument> {
  const store = await aster_ffi.AsterLocalStore.open(database, WORKSPACE)
  try {
    const created = await store.createDocument('create-notes', TITLE)
    const item = created.identity.itemId
    const receipt = created.receipt
    if (!receipt.applied || !receipt.durable || receipt.duplicate !== (original !== null)) {
      throw new Error('Unexpected creation receipt')
    }
    if (original !== null && (item !== original.identity.itemId ||
      receipt.batchId !== original.receipt.batchId || receipt.sequence !== original.receipt.sequence)) {
      throw new Error('Expected the original document and creation receipt')
    }
    const first = await observe(store, item,
      async (reader: AsterDocumentSession, changes: Changes, initial: DocumentState): Promise<void> => {
        if (initial.body?.text !== (original === null ? '' : TEXT)) throw new Error('Unexpected initial body')
        if (original !== null) return

        const retired = reader.states()
        try { await until(retired, () => true) } finally { await retired.cancel() }
        if ((await retired.next()).kind !== 'done') throw new Error('Cancelled subscription remained active')
        report.push('Extra subscription cancelled')

        await observe(store, item,
          async (writer: AsterDocumentSession, _updates: Changes, state: DocumentState): Promise<void> => {
            if (state.body === null) throw new Error('Missing body')
            const saved = await writer.saveBody('write-note', state.body.version, TEXT)
            if (!saved.applied || !saved.durable || saved.duplicate) throw new Error('Expected one durable save')
            report.push('Body saved · receipt ' + saved.sequence.toString())
          })
        const update = await until(changes, (state: DocumentState) => state.body?.text === TEXT)
        if (update.sequence <= initial.sequence || update.identity.itemId !== item ||
          update.bodySave.outcome.tag !== 'Idle' || update.bodySave.receipt !== null) {
          throw new Error('Expected an external edit without a reader receipt')
        }
        report.push('External update · ' + initial.sequence.toString() + ' → ' + update.sequence.toString())
      })
    if (original === null) report.unshift('First frame · ' + first)
    else report.push('Reopened · ' + first + ' · original receipt')
    return created
  } finally {
    try { await store.close() } finally { releaseReference(store) }
  }
}

export async function runExample(directory: string): Promise<string[]> {
  const database = 'sqlite://' + directory + '/notes.db?mode=rwc'
  const report: string[] = []
  try {
    const original = await exercise(database, null, report)
    await exercise(database, original, report)
    report.push('3 sessions · Closed → EOF')
    return report
  } finally { await close() }
}
