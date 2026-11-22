import AsterFfiApple
import Combine
import Foundation

/// A bounded native viewing window. Rust owns ordering, body readiness and execution.
@MainActor
final class ConversationModel: ObservableObject {
    static let turnPageSize: UInt32 = 4
    static let entryPageSize: UInt32 = 1

    @Published private(set) var conversations: [ChatConversation] = []
    @Published private(set) var nextConversation: String?
    @Published private(set) var selected: ChatConversation?
    @Published private(set) var project: LibraryProject?
    @Published private(set) var turns: [ChatTurnRow] = []
    @Published private(set) var bodies: [String: ChatTurnState] = [:]
    @Published private(set) var nextTurn: String?
    @Published private(set) var isOpen = false
    @Published private(set) var loading = false
    @Published private(set) var error: String?
    @Published private(set) var cleanupError: String?
    let commands: ConversationCommands
    private let readerDrain: ConversationDrain

    private var view: AsterConversations?
    private var changes: UniFfiStream<ChatCatalogChange>?
    private var observing: Task<Void, Never>?
    private var querying: Task<Void, Never>?
    private var retiringQuery: Task<Void, Never>?
    private var closing: Task<String?, Never>?
    private var readers: [String: AsterTurnReader] = [:]
    private var streams: [String: UniFfiStream<ChatTurnState>] = [:]
    private var reading: [String: Task<Void, Never>] = [:]
    private var readerEpochs: [String: UUID] = [:]
    private var epoch = makeUUIDv7()
    private var selection = makeUUIDv7()
    private var catalogAfter = ""
    private var turnAfter = ""
    private var showLatest = true
    private var catalogDirty = false
    private var turnsDirty = false
    private var windowInvalidated = false
    private struct EntryPageRequest {
        let item: String
        let afterEntry: String?
        let reader: AsterTurnReader
        let readerEpoch: UUID
    }
    private var entryRequest: EntryPageRequest?

    init(readerDrain: ConversationDrain = ConversationDrain(),
         commands: ConversationCommands = ConversationCommands()) {
        self.readerDrain = readerDrain
        self.commands = commands
    }

    func reportOpenFailure(_ error: Error) { self.error = conversationError(error) }

    /// Takes ownership of an independent conversation view, borrowing the library's Owner.
    func open(_ view: AsterConversations) {
        precondition(self.view == nil && !isOpen && closing == nil)
        self.view = view
        isOpen = true
        error = nil
        epoch = makeUUIDv7()
        let token = epoch
        let stream = view.changes()
        changes = stream
        observing = Task { [weak self] in
            do {
                for try await _ in stream {
                    guard let self, self.isOpen, self.epoch == token else { return }
                    self.refresh()
                }
            } catch {
                if let self, self.isOpen, self.epoch == token { self.error = conversationError(error) }
            }
        }
        refresh()
    }

    func select(_ conversation: ChatConversation?) {
        if selected?.itemId != conversation?.itemId { commands.steerTarget = nil }
        selected = conversation
        selection = makeUUIDv7()
        turnAfter = ""
        showLatest = true
        turns = []
        bodies = [:]
        nextTurn = nil
        entryRequest = nil
        invalidateWindow()
        turnsDirty = true
        replaceQuery()
    }

    func useProject(_ project: LibraryProject) {
        self.project = project
        select(nil)
    }

    func refresh() {
        catalogAfter = ""
        turnAfter = ""
        catalogDirty = true
        turnsDirty = true
        entryRequest = nil
        query()
    }

    func nextConversations() {
        guard !loading, let nextConversation else { return }
        catalogAfter = nextConversation
        catalogDirty = true
        query()
    }

    func nextTurns() {
        guard !loading, let nextTurn else { return }
        turnAfter = nextTurn
        showLatest = false
        invalidateWindow()
        turnsDirty = true
        query()
    }

    func firstTurns() {
        showLatest = false
        turnAfter = ""
        invalidateWindow()
        turnsDirty = true
        query()
    }

    func latestTurns() {
        showLatest = true
        invalidateWindow()
        turnsDirty = true
        query()
    }

    func entryPage(item: String, afterEntry: String?) {
        guard !loading, let reader = readers[item], let readerEpoch = readerEpochs[item] else { return }
        entryRequest = EntryPageRequest(item: item, afterEntry: afterEntry, reader: reader, readerEpoch: readerEpoch)
        query()
    }

    func reloadBodies() {
        invalidateWindow()
        turnsDirty = true
        replaceQuery()
    }

    private func replaceQuery() {
        guard let previous = querying else { query(); return }
        previous.cancel()
        guard retiringQuery == nil else { return }
        retiringQuery = Task {
            await previous.value
            await readerDrain.wait()
            retiringQuery = nil
            if isOpen { query() }
        }
    }

    private func query() {
        guard querying == nil, retiringQuery == nil, isOpen, let view else { return }
        loading = true
        let token = epoch
        querying = Task {
            defer { loading = false; querying = nil }
            await readerDrain.wait()
            while isOpen && epoch == token && !Task.isCancelled {
                let readCatalog = catalogDirty
                let readTurns = turnsDirty
                let entry = entryRequest
                guard readCatalog || readTurns || entry != nil else { return }
                catalogDirty = false; turnsDirty = false; entryRequest = nil
                let selectedToken = selection
                let conversation = selected
                do {
                    if windowInvalidated {
                        windowInvalidated = false
                        for item in Array(readers.keys) { await closeReader(item) }
                    }
                    try Task.checkCancellation()
                    if readCatalog {
                        let page = try await view.page(after: catalogAfter, limit: 64)
                        guard isOpen, epoch == token else { return }
                        // A watch received during the call invalidates its opaque cursor.
                        if !catalogDirty {
                            conversations = page.entries
                            nextConversation = page.nextCursor
                        }
                    }
                    if readTurns {
                        if let node = conversation?.executionNodeId ?? project?.executionNodeId {
                            await commands.open(view: view, executionNode: node)
                        }
                        try Task.checkCancellation()
                        guard isOpen, epoch == token else { return }
                        guard selection == selectedToken else { continue }
                        let page: ChatTurnPage
                        if let conversation {
                            if showLatest {
                                guard let tail = try await latestPage(view, conversation: conversation.itemId,
                                    token: token, selectedToken: selectedToken) else { continue }
                                page = tail
                            } else {
                                page = try await view.turns(conversationId: conversation.itemId,
                                    after: turnAfter, limit: Self.turnPageSize)
                            }
                        } else { page = ChatTurnPage(entries: [], nextCursor: nil) }
                        guard isOpen, epoch == token else { return }
                        guard selection == selectedToken, !turnsDirty else { continue }
                        turns = page.entries
                        nextTurn = page.nextCursor
                        let wanted = Set(page.entries.map { $0.turn.identity.itemId })
                        for item in Array(readers.keys) where !wanted.contains(item) { await closeReader(item) }
                        guard isOpen, epoch == token, selection == selectedToken,
                              !turnsDirty, !windowInvalidated, !Task.isCancelled else { continue }
                        for row in page.entries where readers[row.turn.identity.itemId] == nil {
                            let item = row.turn.identity.itemId
                            let reader = try await view.openTurn(itemId: item, limit: Self.entryPageSize)
                            guard isOpen, epoch == token, selection == selectedToken,
                                  !turnsDirty, !windowInvalidated, !Task.isCancelled else {
                                await drainReader(reader, stream: nil, task: nil)
                                break
                            }
                            observe(reader, item: item, token: token)
                        }
                    }
                    if let entry, selection == selectedToken {
                        guard readerEpochs[entry.item] == entry.readerEpoch,
                              readers[entry.item] === entry.reader else { continue }
                        do {
                            // The click owns this reader and anchor; Rust resolves the current successor.
                            if let entryID = entry.afterEntry {
                                _ = try await entry.reader.pageAfterEntry(entryId: entryID, limit: Self.entryPageSize)
                            } else {
                                _ = try await entry.reader.page(cursor: nil, limit: Self.entryPageSize)
                            }
                        } catch {
                            guard isOpen, epoch == token, selection == selectedToken,
                                  readerEpochs[entry.item] == entry.readerEpoch,
                                  readers[entry.item] === entry.reader else { continue }
                            throw error
                        }
                        guard isOpen, epoch == token, selection == selectedToken,
                              readerEpochs[entry.item] == entry.readerEpoch,
                              readers[entry.item] === entry.reader else { continue }
                    }
                    error = nil
                } catch {
                    if isOpen, epoch == token, !Task.isCancelled { self.error = conversationError(error) }
                }
            }
        }
    }

    /// The typed conversation API has no reverse cursor. Keep only the last four rows while paging metadata.
    private func latestPage(_ view: AsterConversations, conversation: String,
                            token: UUID, selectedToken: UUID) async throws -> ChatTurnPage? {
        var after = ""
        var tail: [ChatTurnRow] = []
        while true {
            try Task.checkCancellation()
            let page = try await view.turns(conversationId: conversation, after: after, limit: 64)
            guard isOpen, epoch == token, selection == selectedToken, !turnsDirty else { return nil }
            tail = Array((tail + page.entries).suffix(Int(Self.turnPageSize)))
            guard let next = page.nextCursor else { return ChatTurnPage(entries: tail, nextCursor: nil) }
            after = next
        }
    }

    private func observe(_ reader: AsterTurnReader, item: String, token: UUID) {
        let readerToken = makeUUIDv7()
        readers[item] = reader
        readerEpochs[item] = readerToken
        bodies[item] = reader.current()
        let stream = reader.states()
        streams[item] = stream
        reading[item] = Task { [weak self] in
            do {
                for try await state in stream {
                    guard let self, self.isOpen, self.epoch == token,
                          self.readerEpochs[item] == readerToken,
                          self.selected?.itemId == state.turn.conversationId else { return }
                    self.bodies[item] = state
                }
            } catch {
                if let self, self.isOpen, self.epoch == token, self.readerEpochs[item] == readerToken {
                    self.error = conversationError(error)
                }
            }
        }
    }

    private func closeReader(_ item: String) async {
        readerEpochs[item] = nil
        let stream = streams.removeValue(forKey: item)
        let reader = readers.removeValue(forKey: item)
        let task = reading.removeValue(forKey: item)
        bodies[item] = nil
        stream?.cancel()
        task?.cancel()
        await drainReader(reader, stream: stream, task: task)
    }

    private func drainReader(_ reader: AsterTurnReader?, stream: UniFfiStream<ChatTurnState>?,
                             task: Task<Void, Never>?) async {
        // Ownership moves from the window to this retained task, including late open results.
        await readerDrain.enqueue {
            do { try await reader?.close() } catch { self.cleanupError = conversationError(error) }
            do { try await stream?.close() } catch { self.cleanupError = conversationError(error) }
            await task?.value
        }.value
    }

    private func invalidateWindow() {
        windowInvalidated = true
        readerEpochs = [:]
        for stream in streams.values { stream.cancel() }
        for task in reading.values { task.cancel() }
    }

    /// Must finish before the document library closes its shared Owner/client.
    @discardableResult func close() async -> String? {
        if let closing { return await closing.value }
        isOpen = false
        commands.stopAdmission()
        epoch = makeUUIDv7()
        changes?.cancel()
        observing?.cancel()
        querying?.cancel()
        let task = Task { () -> String? in
            await retiringQuery?.value
            await querying?.value
            await commands.close()
            if let failure = commands.cleanupError { cleanupError = failure }
            for item in Array(readers.keys) { await closeReader(item) }
            await readerDrain.wait()
            do { try await changes?.close() } catch { cleanupError = conversationError(error) }
            do { try await view?.close() } catch { cleanupError = conversationError(error) }
            await observing?.value
            observing = nil; querying = nil; retiringQuery = nil; changes = nil; view = nil
            turns = []; bodies = [:]; conversations = []
            nextConversation = nil; nextTurn = nil; entryRequest = nil
            loading = false
            closing = nil
            return cleanupError
        }
        closing = task
        return await task.value
    }
}

func conversationError(_ error: Error) -> String {
    if let value = error as? AsterError, case let .Failure(code, message, _) = value {
        if code == "OutcomeUnknown" {
            return "Outcome unknown. Keep this command identity; check the owner before explicitly retrying."
        }
        return "\(code): \(message)"
    }
    if error is CancellationError { return "Observation cancelled. Accepted commands may still be running." }
    return "The conversation operation failed. Reopen the connection and inspect its receipts."
}
