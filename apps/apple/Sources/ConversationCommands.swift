import AsterFfiApple
import Combine
import Foundation

/// Native drafts and owned FFI observations, never a command queue or execution reducer.
@MainActor
final class ConversationCommands: ObservableObject {
    @Published var draft = ""
    @Published var titleDraft = ""
    @Published var modelDraft = ""
    @Published var steerTarget: ChatTurnTarget?
    @Published private(set) var requests: [ChatPendingRequest] = []
    @Published private(set) var hasMoreReceipts = false
    @Published private(set) var available = false
    @Published private(set) var busy = false
    @Published private(set) var refreshing = false
    @Published private(set) var error: String?
    @Published private(set) var cleanupError: String?
    @Published private(set) var outbox: [ChatOutboxEntry] = []
    @Published private(set) var ownerReceipts: [ChatReceipt] = []
    @Published private(set) var hasMoreOwnerReceipts = false
    @Published private(set) var runtimeSnapshot: ChatCommandRuntimeSnapshot?
    @Published private(set) var observationLost = false
    @Published private(set) var unconfirmedCommandID: String?
    private let drain: ConversationDrain

    enum Input {
        case create(title: String, project: String, model: String?)
        case message(conversation: String, text: String, target: ChatTurnTarget?)
        case interrupt(conversation: String, target: ChatTurnTarget)
        case approval(conversation: String, token: ChatRequestToken, response: ChatApprovalResponse)
        case answer(conversation: String, token: ChatRequestToken, answers: [ChatAnswer])
    }

    private var durableActions: AsterDurableConversationActions?
    private var runtimeStream: UniFfiStream<ChatCommandRuntimeSnapshot>?
    private var node: String?
    private var epoch = makeUUIDv7()
    private var observing: Task<Void, Never>?
    private var querying: Task<Void, Never>?
    private var calling: Task<Void, Never>?
    private var opening: Task<Void, Never>?
    private var closing: Task<Void, Never>?
    private var receiptAfter: UInt64 = 0
    private var receiptThrough: UInt64 = 0
    private var ownerReceiptAfter: UInt64 = 0
    private var ownerReceiptThrough: UInt64 = 0
    private var refreshPending = false

    init(drain: ConversationDrain = ConversationDrain()) { self.drain = drain }

    func open(view: AsterConversations, executionNode: String) async {
        if node == executionNode, durableActions != nil, available, !observationLost { return }
        await close()
        guard !Task.isCancelled else { return }
        let token = epoch
        let task = Task { await acquire(view: view, executionNode: executionNode, token: token) }
        opening = task
        await withTaskCancellationHandler {
            await task.value
        } onCancel: { task.cancel() }
        if epoch == token { opening = nil }
    }

    private func acquire(view: AsterConversations, executionNode: String, token: UUID) async {
        do {
            let opened = try await view.durableCommands()
            guard !Task.isCancelled, epoch == token else {
                await drain.enqueue {
                    do { try await opened.close() } catch { self.cleanupError = conversationError(error) }
                }.value
                return
            }
            let snapshot = opened.snapshot()
            guard snapshot.route.targetNodeId == executionNode else {
                await drain.enqueue {
                    do { try await opened.close() } catch { self.cleanupError = conversationError(error) }
                }.value
                error = "This project belongs to a different execution computer."
                return
            }
            durableActions = opened; node = executionNode
            error = nil; observationLost = false
            receiveRuntime(snapshot)
            let stream = opened.watch()
            runtimeStream = stream
            observing = Task { [weak self] in
                do {
                    for try await snapshot in stream {
                        guard let self, self.epoch == token, self.available, !Task.isCancelled else { return }
                        self.receiveRuntime(snapshot)
                        if snapshot.closed { return }
                    }
                    if let self, self.epoch == token, !Task.isCancelled {
                        self.loseLiveObservation()
                        self.error = "Live observation ended. Close and reopen the library to observe current requests."
                    }
                } catch {
                    if let self, self.epoch == token, !Task.isCancelled {
                        self.loseLiveObservation()
                        self.error = conversationError(error)
                    }
                }
            }
        } catch {
            self.error = "Local command controls unavailable. " + conversationError(error)
        }
    }

    private func receiveRuntime(_ snapshot: ChatCommandRuntimeSnapshot) {
        let previousSequence = runtimeSnapshot?.sequence
        let previousRoute = runtimeSnapshot?.route.generation
        runtimeSnapshot = snapshot
        observationLost = false
        available = !snapshot.closed && snapshot.failure == nil
        // This is one complete Rust observation, never a merge of request lists.
        let live = currentLiveObservation(snapshot)
        requests = live?.observation.requests ?? []
        if live == nil || previousRoute != snapshot.route.generation
            || steerTarget?.generation != live?.observation.generation { steerTarget = nil }
        if previousSequence != snapshot.sequence {
            refreshPending = true
            query()
        }
    }

    private func loseLiveObservation() {
        observationLost = true
        requests = []
        steerTarget = nil
        // Cached local admission remains usable; only the borrowed live view expired.
    }

    var liveObservation: ChatRuntimeLive? {
        observationLost ? nil : runtimeSnapshot.flatMap(currentLiveObservation)
    }

    func canControl(_ target: ChatTurnTarget) -> Bool {
        guard canPrepare else { return false }
        return liveObservation?.observation.generation == target.generation
    }

    private func freshLive() -> ChatRuntimeLive? {
        guard available, !observationLost, let durableActions else { return nil }
        receiveRuntime(durableActions.snapshot())
        return liveObservation
    }

    func refresh() {
        if let durableActions {
            do { try durableActions.refresh() } catch { self.error = conversationError(error) }
        }
        receiptAfter = 0
        ownerReceiptAfter = 0
        refreshPending = true
        query()
    }

    func nextReceipts() {
        guard !refreshing, hasMoreReceipts else { return }
        receiptAfter = receiptThrough
        refreshPending = true
        query()
    }

    func nextOwnerReceipts() {
        guard !refreshing, hasMoreOwnerReceipts else { return }
        ownerReceiptAfter = ownerReceiptThrough
        refreshPending = true
        query()
    }

    func reconcile(conversation: String) {
        guard runtimeSnapshot?.route.route == .daemon, let durableActions else { return }
        call { try await durableActions.reconcile(conversationId: conversation) }
    }

    private func query() {
        guard let durableActions else { return }
        queryOutbox(durableActions)
    }

    private func queryOutbox(_ actions: AsterDurableConversationActions) {
        guard querying == nil, available else { return }
        let token = epoch
        refreshing = true
        querying = Task {
            defer { querying = nil; refreshing = false }
            while refreshPending && available && epoch == token && !Task.isCancelled {
                refreshPending = false
                let after = receiptAfter
                let ownerAfter = ownerReceiptAfter
                do {
                    let page = try await actions.page(after: after, limit: 64)
                    guard available, epoch == token, !Task.isCancelled else { return }
                    if !refreshPending {
                        outbox = page.entries
                        receiptThrough = page.through
                        hasMoreReceipts = page.hasMore
                    }
                    if runtimeSnapshot?.route.route == .daemon {
                        let receipts = try await actions.receipts(after: ownerAfter, limit: 64)
                        guard available, epoch == token, !Task.isCancelled else { return }
                        if !refreshPending {
                            ownerReceipts = receipts.entries
                            ownerReceiptThrough = receipts.through
                            hasMoreOwnerReceipts = receipts.hasMore
                        }
                    }
                } catch {
                    if available, epoch == token, !Task.isCancelled { self.error = conversationError(error) }
                    return
                }
            }
        }
    }

    func create(project: LibraryProject) {
        guard node == project.executionNodeId else { return }
        prepare(.create(title: titleDraft, project: project.projectId,
                        model: modelDraft.isEmpty ? nil : modelDraft))
    }

    func send(conversation: ChatConversation) {
        guard node == conversation.executionNodeId, !draft.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty else { return }
        if let target = steerTarget,
           freshLive()?.observation.generation != target.generation { return }
        prepare(.message(conversation: conversation.itemId, text: draft, target: steerTarget))
    }

    func stop(conversation: String, target: ChatTurnTarget) {
        if freshLive()?.observation.generation != target.generation { return }
        prepare(.interrupt(conversation: conversation, target: target))
    }

    func approve(_ request: ChatPendingRequest, response: ChatApprovalResponse) {
        if !isCurrentRequest(request) { return }
        prepare(.approval(conversation: request.conversationId, token: request.token, response: response))
    }

    func answer(_ request: ChatPendingRequest, answers: [ChatAnswer]) {
        if !isCurrentRequest(request) { return }
        prepare(.answer(conversation: request.conversationId, token: request.token, answers: answers))
    }

    private func prepare(_ input: Input) {
        guard let durableActions else { return }
        admit(input, using: durableActions)
    }

    private func isCurrentRequest(_ request: ChatPendingRequest) -> Bool {
        hasLiveRequest(request, in: freshLive())
    }

    /// One FFI call hands the intent to Rust. Swift retains no replay payload or queue.
    private func admit(_ input: Input, using actions: AsterDurableConversationActions) {
        guard canPrepare else { return }
        let id = makeUUIDv7().uuidString.lowercased()
        call {
            do {
                switch input {
                case let .create(title, project, model):
                    _ = try await actions.createTask(commandId: id, title: title, projectId: project, model: model)
                case let .message(conversation, text, target):
                    if let target {
                        _ = try await actions.steer(commandId: id, conversationId: conversation,
                            causeItemId: nil, text: text, target: target)
                    } else {
                        _ = try await actions.send(commandId: id, conversationId: conversation,
                            causeItemId: nil, text: text, documentIds: [])
                    }
                case let .interrupt(conversation, target):
                    _ = try await actions.interrupt(commandId: id, conversationId: conversation, target: target)
                case let .approval(conversation, token, response):
                    _ = try await actions.respondApproval(commandId: id, conversationId: conversation, token: token, response: response)
                case let .answer(conversation, token, answers):
                    _ = try await actions.respondInput(commandId: id, conversationId: conversation, token: token, answers: answers)
                }
                self.unconfirmedCommandID = nil
                if case let .message(_, text, _) = input, self.draft == text { self.draft = "" }
            } catch {
                self.unconfirmedCommandID = id
                throw error
            }
        }
    }

    func checkUnconfirmedCommand() {
        guard let durableActions, let id = unconfirmedCommandID else { return }
        call {
            let found = try await durableActions.query(commandId: id)
            if found != nil { self.unconfirmedCommandID = nil }
            // A missing local row is not evidence that the owner never executed.
        }
    }

    func dismissSubmissionNotice() {
        guard !busy else { return }
        unconfirmedCommandID = nil
    }

    func withdraw(id: String) {
        guard let durableActions else { return }
        call { _ = try await durableActions.withdraw(commandId: id) }
    }

    var canPrepare: Bool { available && !busy && unconfirmedCommandID == nil }

    private func call(_ operation: @escaping @MainActor () async throws -> Void) {
        guard available, !busy else { return }
        busy = true
        let token = epoch
        calling = Task {
            defer { busy = false; calling = nil }
            do { try await operation(); if epoch == token { error = nil; refresh() } }
            catch { if epoch == token { self.error = conversationError(error) } }
        }
    }

    func stopAdmission() {
        available = false
        loseLiveObservation()
        calling?.cancel()
        opening?.cancel()
    }

    func close() async {
        if let closing { await closing.value; return }
        stopAdmission()
        runtimeStream?.cancel(); observing?.cancel(); querying?.cancel()
        // This task must outlive every cancelled query or host close waiter.
        let task = Task {
            await opening?.value
            await calling?.value
            epoch = makeUUIDv7()
            let retiringDurable = durableActions
            let retiringRuntimeStream = runtimeStream
            await drain.enqueue {
                do { try await retiringDurable?.close() } catch { self.cleanupError = conversationError(error) }
                do { try await retiringRuntimeStream?.close() } catch { self.cleanupError = conversationError(error) }
            }.value
            await drain.wait()
            await observing?.value; await querying?.value
            node = nil
            durableActions = nil; runtimeStream = nil; runtimeSnapshot = nil
            outbox = []; ownerReceipts = []; observationLost = false
            observing = nil; querying = nil; calling = nil; opening = nil
            requests = []
            hasMoreReceipts = false; receiptAfter = 0; receiptThrough = 0
            hasMoreOwnerReceipts = false; ownerReceiptAfter = 0; ownerReceiptThrough = 0
            refreshing = false; busy = false; refreshPending = false; steerTarget = nil
            closing = nil
        }
        closing = task
        await task.value
    }
}
