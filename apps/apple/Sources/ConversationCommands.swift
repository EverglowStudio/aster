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
    @Published private(set) var states: [ChatCommandState] = []
    @Published private(set) var receipts: [ChatReceipt] = []
    @Published private(set) var requests: [ChatPendingRequest] = []
    @Published private(set) var hasMoreReceipts = false
    @Published private(set) var available = false
    @Published private(set) var busy = false
    @Published private(set) var refreshing = false
    @Published private(set) var error: String?
    @Published private(set) var cleanupError: String?
    @Published private(set) var pending: Preparation?
    @Published private(set) var outbox: [ChatOutboxEntry] = []
    @Published private(set) var runtimeSnapshot: ChatCommandRuntimeSnapshot?
    @Published private(set) var usesDurableCommands = false
    @Published private(set) var observationLost = false
    @Published private(set) var unconfirmedCommandID: String?
    private let drain: ConversationDrain

    struct Preparation {
        let id: String
        let node: String
        let input: Input
    }
    enum Input {
        case create(title: String, project: String, model: String?)
        case message(conversation: String, text: String, target: ChatTurnTarget?)
        case interrupt(conversation: String, target: ChatTurnTarget)
        case approval(conversation: String, token: ChatRequestToken, response: ChatApprovalResponse)
        case answer(conversation: String, token: ChatRequestToken, answers: [ChatAnswer])
    }

    private var actions: AsterConversationActions?
    private var durableActions: AsterDurableConversationActions?
    private var runtimeStream: UniFfiStream<ChatCommandRuntimeSnapshot>?
    private var node: String?
    private var epoch = UUID()
    private var actionStream: UniFfiStream<ChatExecutionChange>?
    private var observing: Task<Void, Never>?
    private var querying: Task<Void, Never>?
    private var calling: Task<Void, Never>?
    private var opening: Task<Void, Never>?
    private var closing: Task<Void, Never>?
    private var handles: [String: AsterPreparedCommand] = [:]
    private var streams: [String: UniFfiStream<ChatCommandState>] = [:]
    private var watching: [String: Task<Void, Never>] = [:]
    private var receiptAfter: UInt64 = 0
    private var receiptThrough: UInt64 = 0
    private var refreshPending = false

    init(drain: ConversationDrain = ConversationDrain()) { self.drain = drain }

    func open(view: AsterConversations, executionNode: String) async {
        #if !targetEnvironment(macCatalyst)
        await openDurable(view: view, executionNode: executionNode)
        #else
        if node == executionNode, actions != nil, available { return }
        await close()
        guard !Task.isCancelled else { return }
        let token = epoch
        let task = Task { await openActions(view: view, executionNode: executionNode, token: token) }
        opening = task
        // Acquisition may be cancelled; any returned handle is drained by its own task.
        await withTaskCancellationHandler {
            await task.value
        } onCancel: {
            task.cancel()
        }
        if epoch == token { opening = nil }
        #endif
    }

    /// Borrows the existing mobile runtime without probing an online execution service.
    /// Explicitly callable by real mobile-library contracts on either Apple host.
    func openDurable(view: AsterConversations, executionNode: String) async {
        if node == executionNode, durableActions != nil, available, !observationLost { return }
        await close()
        guard !Task.isCancelled else { return }
        let token = epoch
        do {
            let opened = try view.durableCommands()
            let snapshot = opened.snapshot()
            guard snapshot.route.targetNodeId == executionNode else {
                await drain.enqueue {
                    do { try await opened.close() } catch { self.cleanupError = conversationError(error) }
                }.value
                error = "This project belongs to a different execution computer."
                return
            }
            durableActions = opened; node = executionNode; usesDurableCommands = true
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
        return !usesDurableCommands || liveObservation?.observation.generation == target.generation
    }

    private func freshLive() -> ChatRuntimeLive? {
        guard available, !observationLost, let durableActions else { return nil }
        receiveRuntime(durableActions.snapshot())
        return liveObservation
    }

    private func openActions(view: AsterConversations, executionNode: String, token: UUID) async {
        do {
            let opened = try await view.commands(executionNode: executionNode)
            guard !Task.isCancelled, epoch == token else {
                await drain.enqueue {
                    do { try await opened.close() } catch { self.cleanupError = conversationError(error) }
                }.value
                return
            }
            actions = opened; node = executionNode; available = true; error = nil
            let stream = opened.changes()
            actionStream = stream
            observing = Task { [weak self] in
                do {
                    for try await change in stream {
                        guard let self, self.epoch == token, self.available else { return }
                        if let failure = change.failure { self.error = "\(failure.code): \(failure.message)" }
                        if change.closed {
                            self.available = false
                            self.error = self.error ?? "The execution connection closed. Reopen controls to query the owner."
                            return
                        }
                        self.refresh()
                    }
                } catch {
                    if let self, self.epoch == token { self.error = conversationError(error) }
                }
            }
            refresh()
        } catch {
            self.error = "Execution controls unavailable. " + conversationError(error)
        }
    }

    func refresh() {
        if let durableActions {
            do { try durableActions.refresh() } catch { self.error = conversationError(error) }
        }
        receiptAfter = 0
        refreshPending = true
        query()
    }

    func nextReceipts() {
        guard !refreshing, hasMoreReceipts else { return }
        receiptAfter = receiptThrough
        refreshPending = true
        query()
    }

    private func query() {
        if let durableActions { queryOutbox(durableActions); return }
        guard querying == nil, available, let actions else { return }
        let token = epoch
        refreshing = true
        querying = Task {
            defer { querying = nil; refreshing = false }
            while refreshPending && available && epoch == token && !Task.isCancelled {
                refreshPending = false
                do {
                    let page = try await actions.receipts(after: receiptAfter, limit: 64)
                    let pendingRequests = try await actions.requests()
                    guard available, epoch == token, !Task.isCancelled else { return }
                    if !refreshPending {
                        receipts = page.entries
                        receiptThrough = page.through
                        hasMoreReceipts = page.hasMore
                        requests = pendingRequests
                    }
                } catch {
                    if available, epoch == token, !Task.isCancelled { self.error = conversationError(error) }
                    return
                }
            }
        }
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
                do {
                    let page = try await actions.page(after: after, limit: 64)
                    guard available, epoch == token, !Task.isCancelled else { return }
                    if !refreshPending {
                        outbox = page.entries
                        receiptThrough = page.through
                        hasMoreReceipts = page.hasMore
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
        if usesDurableCommands, let target = steerTarget,
           freshLive()?.observation.generation != target.generation { return }
        prepare(.message(conversation: conversation.itemId, text: draft, target: steerTarget))
    }

    func stop(conversation: String, target: ChatTurnTarget) {
        if usesDurableCommands, freshLive()?.observation.generation != target.generation { return }
        prepare(.interrupt(conversation: conversation, target: target))
    }

    func approve(_ request: ChatPendingRequest, response: ChatApprovalResponse) {
        if usesDurableCommands, !isCurrentRequest(request) { return }
        prepare(.approval(conversation: request.conversationId, token: request.token, response: response))
    }

    func answer(_ request: ChatPendingRequest, answers: [ChatAnswer]) {
        if usesDurableCommands, !isCurrentRequest(request) { return }
        prepare(.answer(conversation: request.conversationId, token: request.token, answers: answers))
    }

    private func prepare(_ input: Input) {
        if let durableActions { admit(input, using: durableActions); return }
        guard available, !busy, pending == nil, let node, handles.count < 64 else { return }
        pending = Preparation(id: UUID().uuidString.lowercased(), node: node, input: input)
        retryPreparation()
    }

    private func isCurrentRequest(_ request: ChatPendingRequest) -> Bool {
        hasLiveRequest(request, in: freshLive())
    }

    /// One FFI call hands the intent to Rust. Swift retains no replay payload or queue.
    private func admit(_ input: Input, using actions: AsterDurableConversationActions) {
        guard canPrepare else { return }
        let id = UUID().uuidString.lowercased()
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

    /// Reuses the frozen input and identity even when preparation's durable write was uncertain.
    func retryPreparation() {
        guard available, !busy, let actions, let pending, pending.node == node, handles.count < 64 else { return }
        call {
            let command: AsterPreparedCommand
            switch pending.input {
            case let .create(title, project, model):
                command = try await actions.createTask(commandId: pending.id, title: title, projectId: project, model: model)
            case let .message(conversation, text, target):
                if let target {
                    command = try await actions.steer(commandId: pending.id, conversationId: conversation,
                        causeItemId: nil, text: text, target: target)
                } else {
                    command = try await actions.send(commandId: pending.id, conversationId: conversation,
                        causeItemId: nil, text: text, documentIds: [])
                }
            case let .interrupt(conversation, target):
                command = try actions.interrupt(commandId: pending.id, conversationId: conversation, target: target)
            case let .approval(conversation, token, response):
                command = try actions.respondApproval(commandId: pending.id, conversationId: conversation, token: token, response: response)
            case let .answer(conversation, token, answers):
                command = try actions.respondInput(commandId: pending.id, conversationId: conversation, token: token, answers: answers)
            }
            if Task.isCancelled {
                await self.drain.enqueue {
                    do { try await command.close() } catch { self.cleanupError = conversationError(error) }
                }.value
                throw CancellationError()
            }
            // Retain the exact prepared handle before any transport. No optimistic receipt.
            self.observe(command)
            self.pending = nil
            if case let .message(_, text, _) = pending.input, self.draft == text { self.draft = "" }
            _ = try await command.submit()
        }
    }

    func discardPreparation() {
        guard !busy else { return }
        pending = nil
    }

    func submit(id: String, relay: Bool) {
        guard !usesDurableCommands else { return }
        guard let command = handles[id] else { return }
        call {
            if relay { _ = try await command.submitRelay() }
            else { _ = try await command.submit() }
        }
    }

    func withdraw(id: String, relay: Bool) {
        if let durableActions {
            call { _ = try await durableActions.withdraw(commandId: id) }
            return
        }
        guard let command = handles[id] else { return }
        call {
            if relay { _ = try await command.withdrawRelay() }
            else { _ = try await command.withdraw() }
        }
    }

    func reconcile(conversation: String) {
        if usesDurableCommands { refresh(); return }
        guard let actions else { return }
        call { try await actions.reconcile(conversationId: conversation) }
    }

    func forgetObservation(id: String) {
        guard !busy else { return }
        call { await self.closeCommand(id) }
    }

    func owns(_ id: String) -> Bool { handles[id] != nil }
    var canPrepare: Bool {
        available && !busy && pending == nil && unconfirmedCommandID == nil
            && (usesDurableCommands || handles.count < 64)
    }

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

    private func observe(_ command: AsterPreparedCommand) {
        let state = command.current()
        let id = state.commandId
        handles[id] = command
        states.append(state)
        let stream = command.states()
        streams[id] = stream
        let token = epoch
        watching[id] = Task { [weak self] in
            do {
                for try await value in stream {
                    guard let self, self.epoch == token, self.handles[id] != nil else { return }
                    if let index = self.states.firstIndex(where: { $0.commandId == id }) { self.states[index] = value }
                }
            } catch {
                if let self, self.epoch == token { self.error = conversationError(error) }
            }
        }
    }

    private func closeCommand(_ id: String) async {
        let handle = handles.removeValue(forKey: id)
        let stream = streams.removeValue(forKey: id)
        let task = watching.removeValue(forKey: id)
        stream?.cancel(); task?.cancel()
        await drain.enqueue {
            do { try await handle?.close() } catch { self.cleanupError = conversationError(error) }
            do { try await stream?.close() } catch { self.cleanupError = conversationError(error) }
            await task?.value
        }.value
        states.removeAll { $0.commandId == id }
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
        actionStream?.cancel(); runtimeStream?.cancel(); observing?.cancel(); querying?.cancel()
        // This task must outlive every cancelled query or host close waiter.
        let task = Task {
            await opening?.value
            await calling?.value
            epoch = UUID()
            for id in Array(handles.keys) { await closeCommand(id) }
            let retiringActions = actions
            let retiringStream = actionStream
            let retiringDurable = durableActions
            let retiringRuntimeStream = runtimeStream
            await drain.enqueue {
                do { try await retiringDurable?.close() } catch { self.cleanupError = conversationError(error) }
                do { try await retiringRuntimeStream?.close() } catch { self.cleanupError = conversationError(error) }
                do { try await retiringActions?.close() } catch { self.cleanupError = conversationError(error) }
                do { try await retiringStream?.close() } catch { self.cleanupError = conversationError(error) }
            }.value
            await drain.wait()
            await observing?.value; await querying?.value
            actions = nil; actionStream = nil; node = nil
            durableActions = nil; runtimeStream = nil; runtimeSnapshot = nil
            outbox = []; usesDurableCommands = false; observationLost = false
            observing = nil; querying = nil; calling = nil; opening = nil
            receipts = []; requests = []; states = []
            hasMoreReceipts = false; receiptAfter = 0; receiptThrough = 0
            refreshing = false; busy = false; refreshPending = false; steerTarget = nil
            closing = nil
        }
        closing = task
        await task.value
    }
}
