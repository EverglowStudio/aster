import AsterFfiApple
import Combine
import Foundation
import WeftPeerDiscovery

/// Native navigation, bounded visible pages and host lifetimes. Business facts come from Rust.
@MainActor
final class DocumentModel: ObservableObject {
    let conversations = ConversationModel()
    @Published private(set) var projects: [LibraryProject] = []
    @Published private(set) var projectCursor: String?
    @Published private(set) var sources: [LibrarySource] = []
    @Published private(set) var sourceCursor: String?
    @Published private(set) var project: LibraryProject?
    @Published private(set) var selectedSource: LibrarySource?
    @Published private(set) var document: DocumentReadState?
    @Published private(set) var connection: LibraryConnection?
    @Published private(set) var selections: [LibrarySelection] = []
    @Published private(set) var localSources: [LibraryLocalSource] = []
    @Published private(set) var localCursor: String?
    @Published private(set) var isOpen = false
    @Published private(set) var transitioning = false
    @Published private(set) var loading = false
    @Published private(set) var changingSources = false
    @Published private(set) var lifecycle = "Closed"
    @Published private(set) var hostError: String?
    @Published private(set) var discoveryError: String?
    @Published private(set) var readerError: String?

    private var configuration: LocalConfiguration?
    private var library: AsterLibrary?
    private var control: AsterDaemonControl?
    private var reader: AsterDocumentReader?
    private var readStream: UniFfiStream<DocumentReadState>?
    private var changesStream: UniFfiStream<LibraryChange>?
    private var connectionStream: UniFfiStream<LibraryConnection>?
    private var sourceChangesStream: UniFfiStream<LibrarySourceChange>?
    private var reading: Task<Void, Never>?
    private var observing: Task<Void, Never>?
    private var connecting: Task<Void, Never>?
    private var observingSources: Task<Void, Never>?
    private var transition: Task<Void, Never>?
    private var querying: Task<Void, Never>?
    private var resolvingLink: Task<Void, Never>?
    private let linkLookup = DocumentLinkLookup()
    private var readerLifecycle: DocumentReaderLifecycle?
    private var sourceCommand: Task<Void, Never>?
    private var discovery: PeerDiscoveryBridge?
    private var wantsOpen = false
    private var refreshRequested = false
    private var generation = makeUUIDv7()
    private var readerItem: String?
    private var readerGeneration = makeUUIDv7()
    #if targetEnvironment(macCatalyst)
    // One input draft, retained only for an explicit identical registration retry.
    private var registrationDraft: (root: String, title: String, commandID: String)?
    #endif

    var canManageSources: Bool { control != nil && isOpen && !transitioning }
    var canManageCurrentProject: Bool {
        guard canManageSources, let control, let project else { return false }
        return control.canManageProject(project: project)
    }

    func setActive(_ active: Bool) {
        wantsOpen = active
        if !active { discovery?.stop(); discovery = nil }
        guard transition == nil else { return }
        transitioning = true
        transition = Task {
            defer { transitioning = false; transition = nil }
            while wantsOpen != isOpen {
                do {
                    if wantsOpen { try await openRuntime() } else { try await closeRuntime() }
                } catch {
                    hostError = Self.describe(error)
                    wantsOpen = false
                    do { try await closeRuntime() } catch { hostError = Self.describe(error) }
                    lifecycle = "Connection unavailable"
                    break
                }
            }
        }
    }

    private func openRuntime() async throws {
        hostError = nil
        discoveryError = nil
        lifecycle = "Opening library"
        let config = try configuration ?? LocalConfiguration.load()
        configuration = config
        generation = makeUUIDv7()
        let epoch = generation
        #if targetEnvironment(macCatalyst)
        guard let socket = config.socketPath else { throw LocalConfiguration.failure("Configure the local Aster daemon connection.") }
        let desktop = try await AsterDaemonControl.connect(socketPath: socket, workspaceId: config.workspaceID)
        control = desktop
        let opened = desktop.library()
        #else
        let opened = try await AsterLibrary.openMobile(databaseUrl: config.databaseURL,
            workspaceId: config.workspaceID, configurationPath: config.connectionFile.path)
        #endif
        library = opened
        do { conversations.open(try opened.conversations()) }
        catch { conversations.reportOpenFailure(error) }
        isOpen = true
        lifecycle = "Library open"
        readerLifecycle = DocumentReaderLifecycle(operation: { [weak self, weak opened] in
            guard let self, let opened, self.isOpen, self.generation == epoch else { return false }
            return await self.rebuildReader(library: opened, epoch: epoch)
        })
        let changes = opened.changes()
        changesStream = changes
        observing = Task { [weak self] in
            do {
                for try await _ in changes {
                    guard let self, self.generation == epoch, self.isOpen else { break }
                    self.linkLookup.invalidate()
                    self.refresh()
                }
            } catch { if let self, self.generation == epoch { self.hostError = Self.describe(error) } }
        }
        let connections = opened.connectionStates()
        connectionStream = connections
        connecting = Task { [weak self] in
            do {
                for try await value in connections {
                    guard let self, self.generation == epoch, self.isOpen else { break }
                    self.connection = value
                    if value.phase == .failed {
                        self.hostError = value.error?.message ?? "The configured connection failed."
                        self.setActive(false)
                    }
                    self.readerLifecycle?.connectionChanged(value.phase)
                }
            } catch { if let self, self.generation == epoch { self.hostError = Self.describe(error) } }
        }
        if let control {
            let updates = control.sourceChanges()
            sourceChangesStream = updates
            observingSources = Task { [weak self] in
                do {
                    for try await change in updates {
                        guard let self, self.generation == epoch, self.isOpen else { break }
                        if let error = change.error { self.hostError = error.message }
                        else { self.refresh() }
                    }
                } catch { if let self, self.generation == epoch { self.hostError = Self.describe(error) } }
            }
        }
        #if !targetEnvironment(macCatalyst)
        do {
            let discoveryGeneration = try await opened.beginDiscovery()
            let bridge = try PeerDiscoveryBridge(generation: discoveryGeneration, sink: { [weak self, weak opened] event in
                guard let self, self.generation == epoch, self.isOpen, let opened else { return false }
                do { try opened.discoveryEvent(event: Self.discoveryEvent(event)); return true }
                catch { self.discoveryError = "Local discovery paused. Reopen the library to restart it."; return false }
            }, onFailure: { [weak self] _ in
                self?.discoveryError = "Local discovery is unavailable. Configured routes remain active."
            })
            discovery = bridge
            try bridge.start()
        } catch {
            discovery?.stop()
            discovery = nil
            discoveryError = "Local discovery is unavailable. Configured routes remain active."
        }
        #endif
        refresh()
        selectDocument(selectedSource)
    }

    private static func discoveryEvent(_ event: PeerDiscoveryEvent) -> AppleDiscoveryEvent {
        let kind: AppleDiscoveryKind
        switch event.kind {
        case let .resolved(serviceID, hostname, port, txt):
            kind = .resolved(serviceId: serviceID, hostname: hostname, port: port, txt: txt)
        case let .removed(serviceID): kind = .removed(serviceId: serviceID)
        case .networkChanged: kind = .networkChanged
        case .failed: kind = .failed
        }
        return AppleDiscoveryEvent(generation: event.generation, sequence: event.sequence, kind: kind)
    }

    /// Watch invalidation restarts the live keyset pages; only one query is active.
    func refresh() {
        refreshRequested = true
        guard querying == nil, let library, isOpen else { return }
        let epoch = generation
        loading = true
        querying = Task {
            defer { loading = false; querying = nil }
            while refreshRequested && isOpen && generation == epoch && !Task.isCancelled {
                refreshRequested = false
                do {
                    let page = try await library.projects(after: "", limit: 64)
                    guard generation == epoch, isOpen else { return }
                    projects = page.entries
                    projectCursor = page.nextCursor
                    if let project { try await loadSources(project, after: "", library: library, epoch: epoch) }
                    if let source = selectedSource {
                        let updated = try await library.source(itemId: source.itemId)
                        if selectedSource?.itemId == updated.itemId { selectedSource = updated }
                    }
                    if let control, let project, control.canManageProject(project: project) {
                        let values = try await control.selections()
                        guard generation == epoch, isOpen else { return }
                        if self.project?.itemId == project.itemId {
                            selections = values.filter { $0.projectId == project.projectId }
                            try await loadLocalSources(projectID: project.projectId, after: "", control: control, epoch: epoch)
                        }
                    } else {
                        selections = []
                        localSources = []
                        localCursor = nil
                    }
                } catch {
                    if !Task.isCancelled && generation == epoch { hostError = Self.describe(error) }
                    return
                }
            }
        }
    }

    func nextProjects() {
        guard let after = projectCursor, querying == nil, let library, isOpen else { return }
        let epoch = generation
        loading = true
        querying = Task {
            defer { loading = false; querying = nil; if refreshRequested { refresh() } }
            do {
                let page = try await library.projects(after: after, limit: 64)
                guard generation == epoch, isOpen else { return }
                projects = page.entries
                projectCursor = page.nextCursor
            } catch { if !Task.isCancelled { hostError = Self.describe(error) } }
        }
    }

    func selectProject(_ value: LibraryProject?) {
        guard project?.itemId != value?.itemId else { return }
        project = value
        sources = []
        sourceCursor = nil
        selections = []
        localSources = []
        localCursor = nil
        selectDocument(nil)
        refresh()
    }

    func nextSources() {
        guard let project, let after = sourceCursor, querying == nil, let library, isOpen else { return }
        let epoch = generation
        loading = true
        querying = Task {
            defer { loading = false; querying = nil; if refreshRequested { refresh() } }
            do { try await loadSources(project, after: after, library: library, epoch: epoch) }
            catch { if !Task.isCancelled { hostError = Self.describe(error) } }
        }
    }

    private func loadSources(_ project: LibraryProject, after: String, library: AsterLibrary, epoch: UUID) async throws {
        let page = try await library.sources(projectItemId: project.itemId, after: after, limit: 64)
        guard generation == epoch, isOpen, self.project?.itemId == project.itemId else { return }
        sources = page.entries
        sourceCursor = page.nextCursor
    }

    func nextLocalSources() {
        guard canManageCurrentProject, let project, let after = localCursor, querying == nil, let control else { return }
        let epoch = generation
        loading = true
        querying = Task {
            defer { loading = false; querying = nil; if refreshRequested { refresh() } }
            do { try await loadLocalSources(projectID: project.projectId, after: after, control: control, epoch: epoch) }
            catch { hostError = Self.describe(error) }
        }
    }

    private func loadLocalSources(projectID: String, after: String, control: AsterDaemonControl, epoch: UUID) async throws {
        guard let project, project.projectId == projectID, control.canManageProject(project: project) else { return }
        let page = try await control.localSources(projectId: projectID, after: after, limit: 64)
        guard generation == epoch, isOpen, self.project?.projectId == projectID else { return }
        localSources = page.entries
        localCursor = page.nextCursor
    }

    func selectDocument(_ value: LibrarySource?) {
        if selectedSource?.itemId != value?.itemId {
            resolvingLink?.cancel()
            document = nil
            readerError = nil
        }
        selectedSource = value
        guard isOpen else { return }
        readerLifecycle?.request()
    }

    func reloadReader() {
        guard isOpen, selectedSource != nil else { return }
        readerLifecycle?.request()
    }

    private func rebuildReader(library: AsterLibrary, epoch: UUID) async -> Bool {
        do { try await closeReader() }
        catch {
            // Cleanup failures remain visible even if a later read succeeds.
            hostError = Self.describe(error)
            return isOpen && generation == epoch && selectedSource != nil
        }
        guard isOpen, generation == epoch, !Task.isCancelled,
              let item = selectedSource?.itemId else { return false }
        do {
            let opened = try await library.openDocument(itemId: item)
            guard isOpen, generation == epoch, !Task.isCancelled, selectedSource?.itemId == item else {
                do { try await opened.close() } catch { hostError = Self.describe(error) }
                return false
            }
            reader = opened
            readerItem = item
            let readerEpoch = readerGeneration
            let updates = opened.states()
            readStream = updates
            reading = Task { [weak self] in
                do {
                    for try await state in updates {
                        guard let self, self.isOpen, self.generation == epoch,
                              self.readerGeneration == readerEpoch, self.readerItem == item,
                              self.selectedSource?.itemId == item else { break }
                        self.document = state
                        if state.document.phase == .ready && state.document.error == nil { self.readerError = nil }
                        if let error = state.document.error { self.readerError = error.message }
                        self.readerLifecycle?.readerChanged(state.document.phase)
                    }
                    guard let self, self.isOpen, self.generation == epoch,
                          self.readerGeneration == readerEpoch, self.selectedSource?.itemId == item,
                          !Task.isCancelled else { return }
                    self.readerError = self.readerError ?? "The document reader stopped. Reconnecting to the selected document."
                    self.readerLifecycle?.recover()
                } catch {
                    guard let self, self.isOpen, self.generation == epoch,
                          self.readerGeneration == readerEpoch, self.selectedSource?.itemId == item,
                          !Task.isCancelled else { return }
                    self.readerError = Self.describe(error)
                    self.readerLifecycle?.recover()
                }
            }
            return false
        } catch {
            guard isOpen, generation == epoch, !Task.isCancelled, selectedSource?.itemId == item else { return false }
            readerError = Self.describe(error)
            return true
        }
    }

    func openDocumentLink(_ href: String) {
        guard resolvingLink == nil, let library, let source = selectedSource, isOpen else { return }
        let epoch = generation
        resolvingLink = Task {
            defer { resolvingLink = nil }
            do {
                let target = try await linkLookup.resolve(page: { after in
                    try await library.resolveDocumentLink(itemId: source.itemId, relativeHref: href,
                        after: after, limit: 64)
                }, source: { identity in
                    try await library.source(itemId: identity.itemId)
                })
                guard !Task.isCancelled, isOpen, generation == epoch, selectedSource?.itemId == source.itemId else { return }
                guard let target else {
                    hostError = "This link does not refer to an already published document in the selected project."
                    return
                }
                selectDocument(target)
            } catch {
                if !Task.isCancelled && isOpen && generation == epoch { hostError = Self.describe(error) }
            }
        }
    }

    #if targetEnvironment(macCatalyst)
    func publish(_ url: URL) {
        guard sourceCommand == nil, let control, canManageSources else { return }
        changingSources = true
        sourceCommand = Task {
            let scoped = url.startAccessingSecurityScopedResource()
            defer {
                if scoped { url.stopAccessingSecurityScopedResource() }
                changingSources = false
                sourceCommand = nil
            }
            do {
                let directory = try url.resourceValues(forKeys: [.isDirectoryKey]).isDirectory == true
                let root = directory ? url : url.deletingLastPathComponent()
                if registrationDraft?.root != root.path || registrationDraft?.title != root.lastPathComponent {
                    registrationDraft = (root.path, root.lastPathComponent, makeUUIDv7().uuidString)
                }
                guard let draft = registrationDraft else { return }
                let project = try await control.registerProject(commandId: draft.commandID,
                    title: draft.title, root: draft.root)
                registrationDraft = nil
                _ = try await control.select(projectId: project.projectId,
                    relativePath: directory ? "" : url.lastPathComponent, kind: directory ? .directory : .file)
                // The daemon validates its own access and persists the selection.
                hostError = nil
                selectProject(project)
                refresh()
            } catch { hostError = Self.describe(error) }
        }
    }
    #endif

    func deselect(_ selection: LibrarySelection) {
        guard sourceCommand == nil, let control, canManageCurrentProject,
              selection.projectId == project?.projectId else { return }
        changingSources = true
        sourceCommand = Task {
            defer { changingSources = false; sourceCommand = nil }
            do { try await control.deselect(selectionId: selection.id); hostError = nil; refresh() }
            catch { hostError = Self.describe(error) }
        }
    }

    func reportPickerFailure() { hostError = "The selected source could not be opened. Choose it again and check access permissions." }

    private func closeReader() async throws {
        // A late terminal event from the old reader must not request another open.
        readerGeneration = makeUUIDv7()
        var failure: Error?
        do { try await reader?.close() } catch { failure = error }
        do { try await readStream?.close() } catch { failure = failure ?? error }
        reading?.cancel()
        await reading?.value
        reader = nil
        readStream = nil
        reading = nil
        readerItem = nil
        if let failure { throw failure }
    }

    private func closeRuntime() async throws {
        lifecycle = "Closing library"
        isOpen = false
        generation = makeUUIDv7()
        resolvingLink?.cancel()
        discovery?.stop()
        discovery = nil
        querying?.cancel()
        await querying?.value
        await resolvingLink?.value
        await sourceCommand?.value
        await readerLifecycle?.stop()
        readerLifecycle = nil
        var failure: Error?
        if let message = await conversations.close() { failure = LocalConfiguration.failure(message) }
        do { try await closeReader() } catch { failure = error }
        do { try await changesStream?.close() } catch { failure = failure ?? error }
        do { try await connectionStream?.close() } catch { failure = failure ?? error }
        do { try await sourceChangesStream?.close() } catch { failure = failure ?? error }
        observing?.cancel()
        connecting?.cancel()
        observingSources?.cancel()
        do { try await library?.close() } catch { failure = failure ?? error }
        await observing?.value
        await connecting?.value
        await observingSources?.value
        changesStream = nil
        connectionStream = nil
        sourceChangesStream = nil
        observing = nil
        connecting = nil
        observingSources = nil
        library = nil
        control = nil
        connection = nil
        lifecycle = failure == nil ? "Closed" : "Close failed"
        if let failure { throw failure }
    }

    static func describe(_ error: Error) -> String {
        if let failure = error as? AsterError, case let .Failure(code, message, _) = failure {
            if code == "OutcomeUnknown" {
                return "The source change may have completed. Refresh Sources to check before trying again."
            }
            return "\(code): \(message)"
        }
        let native = error as NSError
        if native.domain == "AsterHost" { return native.localizedDescription }
        return "The native operation failed. Check the private connection configuration and source permissions."
    }
}
