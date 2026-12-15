import Foundation
import SQLite3

private let workspace = "aster-document-example"
private let title = "Shared field notes"
private let text = "A second session recorded a new observation."

private enum DocumentCheck: Error {
    case identity, creation, body, subscription, save, externalEdit, drain
}

private func withStore<T>(_ database: String, _ use: (AsterLocalStore) async throws -> T) async throws -> T {
    let store = try await AsterLocalStore.open(databaseUrl: database, workspaceId: workspace)
    let result: Result<T, Error>
    do { result = .success(try await use(store)) }
    catch { result = .failure(error) }
    // A cancelled SwiftUI task must still wait for the SQLite owner to drain.
    try await Task { try await store.close() }.value
    return try result.get()
}

// Keep reading the original stream through Closed and EOF after the last ready frame.
private func observe(
    _ store: AsterLocalStore, _ identity: DocumentIdentity,
    onReady: (AsterDocumentSession, DocumentState, DocumentBody) async throws -> Bool
) async throws -> DocumentPhase {
    let session = try await store.openDocument(itemId: identity.itemId)
    let states = session.states()
    var first: DocumentPhase?
    var closing = false
    var closed = false
    do {
        for try await state in states {
            if first == nil { first = state.phase }
            guard state.identity == identity, state.error == nil else { throw DocumentCheck.identity }
            guard !closed else { throw DocumentCheck.drain }
            if state.phase == .closed {
                guard closing else { throw DocumentCheck.drain }
                closed = true
            } else if !closing, state.phase == .ready, let body = state.body, body.availability == .ready {
                guard state.metadata?.title == title, state.metadata?.bodyRef == identity.itemId,
                      body.selected else { throw DocumentCheck.body }
                if try await onReady(session, state, body) {
                    try await session.close()
                    closing = true
                }
            }
        }
        guard let first, closed else { throw DocumentCheck.drain }
        return first
    } catch {
        let cleanup = await Task { try await session.close() }.result
        try await states.close()
        try cleanup.get()
        throw error
    }
}

func runExample(in directory: URL) async throws -> [String] {
    let path = directory.appending(path: "notes.db").path(percentEncoded: true)
    let database = "sqlite://\(path)?mode=rwc"
    var report = [String]()
    let original = try await withStore(database) { store in
        let created = try await store.createDocument(commandId: "create-notes", title: title)
        let receipt = created.receipt
        guard created.identity.workspaceId == workspace, receipt.applied, receipt.durable,
              !receipt.duplicate else { throw DocumentCheck.creation }

        var before: UInt64?
        let first = try await observe(store, created.identity) { reader, state, body in
            if let before {
                guard body.text == text else { return false }
                guard state.sequence > before, state.bodySave.outcome == .idle,
                      state.bodySave.receipt == nil else { throw DocumentCheck.externalEdit }
                report.append("External update · \(before) → \(state.sequence)")
                return true
            }

            guard body.text == "" else { throw DocumentCheck.body }
            before = state.sequence
            let retired = reader.states()
            var extra = retired.makeAsyncIterator()
            let current = try await extra.next()
            retired.cancel()
            try await retired.close()
            guard current?.identity == created.identity, current?.error == nil, try await extra.next() == nil else {
                throw DocumentCheck.subscription
            }
            report.append("Extra subscription cancelled")

            _ = try await observe(store, created.identity) { writer, _, ready in
                guard ready.text == "" else { throw DocumentCheck.body }
                let saved = try await writer.saveBody(commandId: "write-note",
                                                      expectedVersion: ready.version, text: text)
                guard saved.applied, saved.durable, !saved.duplicate else { throw DocumentCheck.save }
                report.append("Body saved · receipt \(saved.sequence)")
                return true
            }
            return false
        }
        report.insert("First frame · \(first)", at: 0)
        return created
    }

    try await withStore(database) { store in
        let reopened = try await store.createDocument(commandId: "create-notes", title: title)
        let receipt = reopened.receipt
        guard reopened.identity == original.identity, receipt.batchId == original.receipt.batchId,
              receipt.sequence == original.receipt.sequence,
              receipt.duplicate, receipt.durable, receipt.applied else { throw DocumentCheck.creation }
        let first = try await observe(store, reopened.identity) { _, _, body in
            guard body.text == text else { throw DocumentCheck.body }
            return true
        }
        report.append("Reopened · \(first) · original receipt")
    }
    report.append("3 sessions · Closed → EOF")
    return report
}
