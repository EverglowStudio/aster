package uniffi.example

import java.io.File
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.withContext
import uniffi.aster_ffi.AsterDocumentSession
import uniffi.aster_ffi.AsterLocalStore
import uniffi.aster_ffi.CreatedDocument
import uniffi.aster_ffi.DocumentBodyAvailability
import uniffi.aster_ffi.DocumentPhase
import uniffi.aster_ffi.DocumentSaveOutcome
import uniffi.aster_ffi.DocumentState

private const val WORKSPACE = "aster-document-example"
private const val TITLE = "Shared field notes"
private const val TEXT = "A second session recorded a new observation."

// Keep collecting the same subscription after close to verify Closed followed by EOF.
private suspend fun AsterLocalStore.observe(
    itemId: String,
    onReady: suspend (AsterDocumentSession, DocumentState) -> Boolean,
): DocumentPhase {
    val session = openDocument(itemId)
    var first: DocumentPhase? = null
    var closing = false
    var closed = false
    try {
        session.states().collect { state ->
            if (first == null) first = state.phase
            check(!closed && state.error == null)
            check(state.identity.itemId == itemId && state.identity.workspaceId == WORKSPACE)
            if (state.phase == DocumentPhase.CLOSED) {
                check(closing)
                closed = true
            } else if (!closing && state.phase == DocumentPhase.READY &&
                state.body?.availability == DocumentBodyAvailability.READY) {
                check(state.metadata?.title == TITLE && state.body?.selected == true)
                if (onReady(session, state)) {
                    session.close()
                    closing = true
                }
            }
        }
        check(closed) { "Document ended before Closed" }
        return checkNotNull(first)
    } finally {
        withContext(NonCancellable) {
            try { if (!closing) session.close() } finally { session.destroy() }
        }
    }
}

private suspend fun exercise(
    database: String,
    original: CreatedDocument?,
    report: MutableList<String>,
): CreatedDocument {
    val store = AsterLocalStore.open(database, WORKSPACE)
    try {
        val created = store.createDocument("create-notes", TITLE)
        val receipt = created.receipt
        check(receipt.applied && receipt.durable && receipt.duplicate == (original != null))
        if (original != null) {
            check(created.identity == original.identity)
            check(receipt.batchId == original.receipt.batchId && receipt.sequence == original.receipt.sequence)
        }

        val item = created.identity.itemId
        var initialSequence: ULong? = null
        val first = store.observe(item) { reader, state ->
            val body = checkNotNull(state.body)
            val before = initialSequence
            when {
                original != null -> {
                    check(body.text == TEXT)
                    true
                }
                before == null -> {
                    check(body.text == "")
                    initialSequence = state.sequence
                    // use waits for cleanup when first() ends the extra subscription.
                    val current = reader.states().use { it.first() }
                    check(current.identity == created.identity && current.error == null)
                    report.add("Extra subscription cancelled")

                    store.observe(item) { writer, ready ->
                        val saved = writer.saveBody("write-note", checkNotNull(ready.body).version, TEXT)
                        check(saved.applied && saved.durable && !saved.duplicate)
                        report.add("Body saved · receipt ${saved.sequence}")
                        true
                    }
                    false
                }
                body.text == TEXT -> {
                    check(state.sequence > before && state.bodySave.outcome == DocumentSaveOutcome.IDLE)
                    check(state.bodySave.receipt == null)
                    report.add("External update · $before → ${state.sequence}")
                    true
                }
                else -> false
            }
        }
        if (original == null) report.add(0, "First frame · $first")
        else report.add("Reopened · $first · original receipt")
        return created
    } finally {
        withContext(NonCancellable) {
            try { store.close() } finally { store.destroy() }
        }
    }
}

suspend fun runExample(directory: File): List<String> {
    val database = "sqlite://${File(directory, "notes.db").absolutePath}?mode=rwc"
    val report = mutableListOf<String>()
    val original = exercise(database, null, report)
    exercise(database, original, report)
    report.add("3 sessions · Closed → EOF")
    return report
}
