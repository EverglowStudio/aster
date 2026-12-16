import AsterFfiApple
import Combine
import Foundation

/// Native drafts and one borrowed observation. Rust owns admission, original command
/// identities, eligibility, receipt pages and the lifetime of every accepted call.
@MainActor
final class ConversationCommands: ObservableObject {
    @Published var draft = "" { didSet { draftID = makeUUIDv7().uuidString } }
    @Published var titleDraft = ""
    @Published var modelDraft = ""
    @Published private(set) var frame: ChatCommandPanelState?
    @Published private(set) var cleanupError: String?
    @Published private var hostError: String?
    private var draftID = makeUUIDv7().uuidString
    private let drain: ConversationDrain
    private var actions: AsterDurableConversationActions?
    private var panel: AsterCommandPanel?
    private var stream: UniFfiStream<ChatCommandPanelState>?
    private var observing: Task<Void, Never>?
    private var opening: Task<Void, Never>?
    private var closing: Task<Void, Never>?

    var requests: [ChatPendingRequest] { liveObservation?.observation.requests ?? [] }
    var available: Bool { frame?.available ?? false }
    var canSubmit: Bool { frame?.canSubmit ?? false }
    var canPrepare: Bool { frame?.canPrepare ?? false }
    var busy: Bool { frame?.busy ?? false }
    var refreshing: Bool { frame?.refreshing ?? false }
    var error: String? { hostError ?? frame?.error?.message }
    var outbox: [ChatOutboxEntry] { frame?.outbox ?? [] }
    var ownerReceipts: [ChatReceipt] { frame?.ownerReceipts ?? [] }
    var ownerOnly: [ChatReceipt] { frame?.ownerOnly ?? [] }
    var hasOwnerPage: Bool { frame?.hasOwnerPage ?? false }
    var hasMoreReceipts: Bool { frame?.hasMoreOutbox ?? false }
    var hasMoreOwnerReceipts: Bool { frame?.hasMoreOwner ?? false }
    var runtimeSnapshot: ChatCommandRuntimeSnapshot? { frame?.runtime }
    var liveObservation: ChatRuntimeLive? { frame?.runtime.live }
    var unconfirmedCommandID: String? { frame?.unconfirmed }
    var steerTarget: ChatTurnTarget? {
        get { frame?.steer }
        set { apply { try $0.steer(target: newValue) } }
    }

    init(drain: ConversationDrain = ConversationDrain()) { self.drain = drain }

    func bind(_ conversation: String?) {
        opening?.cancel()
        guard let panel else { return }
        panel.select(conversationId: conversation)
        receive(panel.current())
    }

    func open(view: AsterConversations, executionNode: String, conversation: String? = nil) async {
        if let closing { await closing.value }
        if let opening { await opening.value }
        guard !Task.isCancelled else { return }
        if panel?.canBind(executionNode: executionNode) == true {
            bind(conversation)
            return
        }
        await close()
        guard !Task.isCancelled else { return }
        let task = Task { await acquire(view: view, node: executionNode, conversation: conversation) }
        opening = task
        await withTaskCancellationHandler {
            await task.value
        } onCancel: { task.cancel() }
        opening = nil
    }

    private func acquire(view: AsterConversations, node: String, conversation: String?) async {
        do {
            let opened = try await view.durableCommands()
            do {
                try Task.checkCancellation()
                let controls = try opened.panel(executionNode: node)
                controls.select(conversationId: conversation)
                actions = opened
                panel = controls
                hostError = nil
                receive(controls.current())
                let updates = controls.states()
                stream = updates
                observing = Task { [weak self] in
                    do {
                        for try await _ in updates {
                            guard let self, !Task.isCancelled else { return }
                            // A synchronous input may be newer than an already queued frame.
                            self.receive(controls.current())
                        }
                    } catch {
                        if !Task.isCancelled { self?.hostError = conversationError(error) }
                    }
                }
            } catch {
                await drain.enqueue {
                    do { try await opened.close() } catch { self.reportCleanup(error) }
                }.value
                throw error
            }
        } catch {
            if !Task.isCancelled { hostError = "Command controls unavailable. " + conversationError(error) }
        }
    }

    private func receive(_ value: ChatCommandPanelState) {
        frame = value
        if value.acceptedDraft == draftID { draft = "" }
    }

    private func apply(_ operation: (AsterCommandPanel) throws -> Void) {
        guard let panel else { return }
        do {
            try operation(panel)
            hostError = nil
            receive(panel.current())
        } catch { hostError = conversationError(error) }
    }

    func canControl(_ target: ChatTurnTarget) -> Bool { panel?.canControl(target: target) ?? false }
    func canAnswer(_ request: ChatPendingRequest) -> Bool {
        panel?.canAnswer(conversationId: request.conversationId, token: request.token) ?? false
    }
    func refresh() { apply { try $0.refresh() } }
    func nextReceipts() { apply { $0.nextOutbox() } }
    func nextOwnerReceipts() { apply { $0.nextOwner() } }
    func dismissSubmissionNotice() { apply { $0.dismissNotice() } }
    func checkUnconfirmedCommand() {
        if let id = unconfirmedCommandID { apply { _ = try $0.checkOriginal(commandId: id) } }
    }
    func checkReceipt(_ action: ChatReceiptAction) { apply { _ = try $0.checkReceipt(action: action) } }
    func withdraw(id: String) { apply { _ = try $0.withdraw(commandId: id) } }

    func create(project: LibraryProject) {
        apply { _ = try $0.createTask(project: project, title: titleDraft, model: modelDraft.isEmpty ? nil : modelDraft) }
    }
    func send(conversation: ChatConversation) {
        apply { _ = try $0.send(conversation: conversation, text: draft, target: steerTarget, draft: draftID) }
    }
    func stop(conversation: String, target: ChatTurnTarget) {
        apply { _ = try $0.interrupt(conversationId: conversation, target: target) }
    }
    func approve(_ request: ChatPendingRequest, response: ChatApprovalResponse) {
        apply { _ = try $0.respondApproval(conversationId: request.conversationId, token: request.token, response: response) }
    }
    func answer(_ request: ChatPendingRequest, answers: [ChatAnswer]) {
        apply { _ = try $0.respondInput(conversationId: request.conversationId, token: request.token, answers: answers) }
    }

    func stopAdmission() {
        opening?.cancel()
        observing?.cancel()
        stream?.cancel()
        frame = nil
        panel = nil
    }

    private func reportCleanup(_ error: Error) {
        cleanupError = cleanupMessage(cleanupError, adding: conversationError(error))
    }

    /// The parent presents the final failures after the command sheet is gone.
    func finishLibrary() async -> String? {
        await close()
        defer { cleanupError = nil; hostError = nil }
        return cleanupError
    }

    func close() async {
        if let closing { await closing.value; return }
        stopAdmission()
        let task = Task {
            await opening?.value
            await observing?.value
            if actions != nil || stream != nil {
                await drain.enqueue {
                    do { try await self.actions?.close() } catch { self.reportCleanup(error) }
                    do { try await self.stream?.close() } catch { self.reportCleanup(error) }
                }.value
            }
            await drain.wait()
            actions = nil; stream = nil; observing = nil; opening = nil
            closing = nil
        }
        closing = task
        await task.value
    }
}
