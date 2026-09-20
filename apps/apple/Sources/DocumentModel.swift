import AsterFfiApple
import Foundation
import Combine

enum DocumentField: String, CaseIterable, Identifiable {
    case title, body
    var id: Self { self }
}

struct DocumentDraft {
    let commandID: String
    let identity: DocumentIdentity
    let version: [DocumentPeerVersion]
    var value: String
}

struct DocumentEditor {
    var draft: DocumentDraft?
    var submitted: DocumentDraft?
    var outcomeWasUnknown = false
}

/// Swift owns drafts, focus (in the view) and host lifetimes. Complete business state is Rust's.
@MainActor
final class DocumentModel: ObservableObject {
    @Published private(set) var state: DocumentState?
    @Published private(set) var isOpen = false
    @Published private(set) var transitioning = false
    @Published private(set) var lifecycle = "Closed"
    @Published private(set) var hostError: String?
    @Published private(set) var fixture = "local"
    @Published private(set) var titleEditor = DocumentEditor()
    @Published private(set) var bodyEditor = DocumentEditor()
    @Published private(set) var writing: Set<DocumentField> = []

    private var configuration: LocalConfiguration?
    private var store: AsterLocalStore?
    private var session: AsterDocumentSession?
    private var stream: UniFfiStream<DocumentState>?
    private var reader: Task<Void, Never>?
    private var writes: [DocumentField: Task<Void, Never>] = [:]
    private var transition: Task<Void, Never>?
    private var wantsOpen = false
    private var generation = UUID()
    private var identity: DocumentIdentity?

    var ready: Bool { isOpen && !transitioning && state?.phase == .ready && state?.metadata?.alive == true }

    func editor(_ field: DocumentField) -> DocumentEditor {
        field == .title ? titleEditor : bodyEditor
    }

    func saveState(_ field: DocumentField) -> DocumentSaveState? {
        field == .title ? state?.titleSave : state?.bodySave
    }

    func value(_ field: DocumentField) -> String {
        if let draft = editor(field).draft { return draft.value }
        return field == .title ? state?.metadata?.title ?? "" : state?.body?.text ?? ""
    }

    func canEdit(_ field: DocumentField) -> Bool {
        ready && !writing.contains(field) && editor(field).submitted == nil
            && (field == .title || (state?.body?.availability == .ready && state?.body?.text != nil))
    }

    func canRetry(_ field: DocumentField) -> Bool {
        ready && !writing.contains(field) && editor(field).submitted != nil
    }

    private func updateEditor(_ field: DocumentField, _ update: (inout DocumentEditor) -> Void) {
        if field == .title { update(&titleEditor) } else { update(&bodyEditor) }
    }

    func setValue(_ value: String, for field: DocumentField) {
        guard canEdit(field), let state else { return }
        let version = field == .title ? state.metadata?.version : state.body?.version
        guard let version else { return }
        updateEditor(field) {
            if $0.draft == nil {
                $0.draft = DocumentDraft(commandID: UUID().uuidString, identity: state.identity,
                    version: version, value: value)
            } else {
                $0.draft?.value = value
            }
        }
    }

    func useLatest(_ field: DocumentField) {
        guard canEdit(field) else { return }
        updateEditor(field) { $0 = DocumentEditor() }
    }

    func save(_ field: DocumentField) {
        guard canEdit(field), let draft = editor(field).draft else { return }
        // A new user action gets a new ID; an explicit retry reuses this frozen request.
        let request = DocumentDraft(commandID: UUID().uuidString, identity: draft.identity,
            version: draft.version, value: draft.value)
        updateEditor(field) { $0.submitted = request; $0.outcomeWasUnknown = false }
        send(request, field: field)
    }

    func retry(_ field: DocumentField) {
        guard canRetry(field), let request = editor(field).submitted else { return }
        send(request, field: field)
    }

    private func send(_ request: DocumentDraft, field: DocumentField) {
        guard let session, request.identity == identity else { return }
        writing.insert(field)
        writes[field] = Task {
            defer { writing.remove(field); writes[field] = nil }
            do {
                if field == .title {
                    _ = try await session.saveTitle(commandId: request.commandID,
                        expectedVersion: request.version, title: request.value)
                } else {
                    _ = try await session.saveBody(commandId: request.commandID,
                        expectedVersion: request.version, text: request.value)
                }
            } catch {
                updateEditor(field) { editor in
                    guard editor.submitted?.commandID == request.commandID else { return }
                    if let failure = error as? AsterError,
                       case let .Failure(code, _) = failure, code == "OutcomeUnknown" {
                        editor.outcomeWasUnknown = true
                    }
                    if !editor.outcomeWasUnknown { editor.submitted = nil }
                }
                hostError = Self.describe(error)
            }
        }
    }

    private func receive(_ next: DocumentState, generation: UUID) {
        guard generation == self.generation, next.identity == identity else { return }
        state = next
        for field in DocumentField.allCases {
            let channel = field == .title ? next.titleSave : next.bodySave
            updateEditor(field) { editor in
                guard let request = editor.submitted, request.identity == next.identity,
                      request.commandID == channel.commandId,
                      request.version == channel.expectedVersion else { return }
                if channel.outcome == .outcomeUnknown { editor.outcomeWasUnknown = true }
                guard channel.pending == 0 else { return }
                switch channel.outcome {
                case .acknowledged:
                    guard let receipt = channel.receipt, receipt.durable && receipt.applied else { return }
                    editor = DocumentEditor()
                case .conflict, .failure:
                    if !editor.outcomeWasUnknown { editor.submitted = nil }
                case .idle, .outcomeUnknown: break
                }
            }
        }
    }

    /// Coalesce foreground changes into one serialized open/close loop, without cancelling writes.
    func setActive(_ active: Bool) {
        wantsOpen = active
        guard transition == nil else { return }
        transitioning = true
        transition = Task {
            defer { transitioning = false; transition = nil }
            while wantsOpen != isOpen {
                let opening = wantsOpen
                do {
                    if wantsOpen { try await openRuntime() }
                    else { try await closeRuntime() }
                } catch {
                    hostError = Self.describe(error)
                    wantsOpen = false
                    if store != nil || session != nil || stream != nil {
                        do { try await closeRuntime() }
                        catch { hostError = "\(hostError ?? "")\nClose: \(Self.describe(error))" }
                    }
                    lifecycle = opening ? "Open failed" : "Close failed"
                    break
                }
            }
        }
    }

    private func openRuntime() async throws {
        hostError = nil
        lifecycle = "Opening local document"
        let config = try configuration ?? LocalConfiguration.load()
        configuration = config
        fixture = config.fixture
        generation = UUID()
        let generation = generation
        let opened = try await AsterLocalStore.open(databaseUrl: config.databaseURL, workspaceId: config.workspaceID)
        store = opened
        // This S01 fixture has one document. Retrying its stable creation command never replaces edits.
        let created = try await opened.createDocument(commandId: "s01-document", title: "Aster document")
        guard created.receipt.durable && created.receipt.applied else {
            throw LocalConfiguration.failure("Document creation was not durably acknowledged")
        }
        if let identity, identity != created.identity {
            throw LocalConfiguration.failure("The document identity changed while reopening")
        }
        identity = created.identity
        let openedSession = try await opened.openDocument(itemId: created.identity.itemId)
        session = openedSession
        state = nil
        let updates = openedSession.states()
        stream = updates
        reader = Task { [weak self] in
            do {
                for try await next in updates { self?.receive(next, generation: generation) }
                if let self, self.generation == generation, !self.transitioning {
                    self.lifecycle = "Document updates ended"
                }
            } catch {
                if let self, self.generation == generation { self.hostError = Self.describe(error) }
            }
        }
        isOpen = true
        lifecycle = "Local document open"
    }

    private func closeRuntime() async throws {
        lifecycle = "Closing local document"
        // Drain in-flight commands, the Rust session, its stream, then the client/database owner.
        // Continue all cleanup steps even when an earlier close reports an error.
        for task in Array(writes.values) { await task.value }
        var failure: Error?
        do { try await session?.close() } catch { failure = error }
        await reader?.value
        do { try await stream?.close() } catch { failure = failure ?? error }
        do { try await store?.close() } catch { failure = failure ?? error }
        session = nil
        stream = nil
        reader = nil
        store = nil
        writes.removeAll()
        isOpen = false
        lifecycle = failure == nil ? "Closed" : "Close failed"
        if let failure { throw failure }
    }

    private static func describe(_ error: Error) -> String {
        if let failure = error as? AsterError, case let .Failure(code, message) = failure {
            return "\(code): \(message)"
        }
        return error.localizedDescription
    }
}
