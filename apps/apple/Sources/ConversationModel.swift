import AsterFfiApple
import Combine
import Foundation

/// The Rust window owns the visible pages, body leases and entry navigation.
/// This adapter owns a single generated stream and the native command controls.
@MainActor
final class ConversationModel: ObservableObject {
    @Published private(set) var frame: ChatWindowState?
    @Published private(set) var isOpen = false
    @Published private(set) var cleanupError: String?
    @Published private var hostError: String?
    let commands: ConversationCommands
    private let readerDrain: ConversationDrain
    private var view: AsterConversations?
    private var window: AsterConversationWindow?
    private var stream: UniFfiStream<ChatWindowState>?
    private var observing: Task<Void, Never>?
    private var closing: Task<String?, Never>?

    var conversations: [ChatConversation] { frame?.conversations ?? [] }
    var nextConversation: String? { frame?.nextConversation }
    var selected: ChatConversation? { frame?.selected }
    var project: LibraryProject? { frame?.project }
    var turns: [ChatTurnRow] { frame?.turns ?? [] }
    var bodies: [String: ChatTurnState] {
        Dictionary(uniqueKeysWithValues: (frame?.bodies ?? []).map { ($0.turn.identity.itemId, $0) })
    }
    var nextTurn: String? { frame?.nextTurn }
    var loading: Bool { frame?.loading ?? false }
    var error: String? { hostError ?? frame?.error?.message }

    init(readerDrain: ConversationDrain = ConversationDrain(),
         commands: ConversationCommands = ConversationCommands()) {
        self.readerDrain = readerDrain
        self.commands = commands
    }

    func reportOpenFailure(_ error: Error) { hostError = conversationError(error) }

    func open(_ view: AsterConversations) {
        precondition(self.view == nil && closing == nil)
        self.view = view
        cleanupError = nil
        do {
            let window = try view.window()
            self.window = window
            isOpen = true
            hostError = nil
            frame = window.current()
            let stream = window.states()
            self.stream = stream
            observing = Task { [weak self] in
                do {
                    for try await _ in stream {
                        guard let self, !Task.isCancelled else { return }
                        let state = window.current()
                        self.frame = state
                        if let failure = state.cleanupError { self.cleanupError = failure.message }
                        if let node = state.executionNode {
                            await self.commands.open(view: view, executionNode: node, conversation: state.selected?.itemId)
                        }
                    }
                } catch {
                    if !Task.isCancelled { self?.reportOpenFailure(error) }
                }
            }
        } catch { reportOpenFailure(error) }
    }

    func select(_ conversation: ChatConversation?) {
        commands.bind(conversation?.itemId)
        window?.select(itemId: conversation?.itemId)
        frame = window?.current()
    }
    func useProject(_ project: LibraryProject) {
        commands.bind(nil)
        window?.useProject(project: project)
        frame = window?.current()
    }
    func refresh() { window?.refresh() }
    func nextConversations() { window?.nextConversations() }
    func firstTurns() { window?.firstTurns() }
    func latestTurns() { window?.latestTurns() }
    func nextTurns() { window?.nextTurns() }
    func reloadBodies() { window?.reloadBodies() }
    func entryPage(window token: UInt64, item: String, afterEntry: String?) {
        window?.entry(window: token, item: item, after: afterEntry)
    }

    private func reportCleanup(_ message: String) {
        cleanupError = cleanupMessage(cleanupError, adding: message)
    }

    /// Generated close forwards cancellation, so teardown must outlive its waiter.
    @discardableResult func close() async -> String? {
        if let closing { return await closing.value }
        isOpen = false
        commands.stopAdmission()
        stream?.cancel()
        observing?.cancel()
        let task = Task { () -> String? in
            await observing?.value
            await readerDrain.enqueue {
                do { try await self.window?.close() } catch { self.reportCleanup(conversationError(error)) }
                do { try await self.stream?.close() } catch { self.reportCleanup(conversationError(error)) }
            }.value
            if let failure = await commands.finishLibrary() { reportCleanup(failure) }
            do { try await view?.close() } catch { reportCleanup(conversationError(error)) }
            stream = nil; observing = nil; window = nil; view = nil; frame = nil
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
