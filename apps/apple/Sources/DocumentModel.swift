import AsterFfiApple
import Combine
import Foundation
import WeftPeerDiscovery

/// The host retains a single generated workspace stream and native resources.
@MainActor
final class DocumentModel: ObservableObject {
    let conversations = ConversationModel()
    @Published private var frame: LibraryWorkspaceState?
    @Published private var nativeError: String?
    @Published private(set) var isOpen = false
    @Published private(set) var transitioning = false
    @Published private(set) var changingSources = false
    @Published private(set) var lifecycle = "Closed"
    @Published private(set) var discoveryError: String?

    private var configuration: LocalConfiguration?
    private var library: AsterLibrary?
    private var control: AsterDaemonControl?
    private var workspace: AsterWorkspace?
    private var position: AsterReadingPosition?
    private var stream: UniFfiStream<LibraryWorkspaceState>?
    private var observing: Task<Void, Never>?
    private var transition: Task<Void, Never>?
    private var sourceCommand: Task<Void, Never>?
    private var discovery: PeerDiscoveryBridge?
    private var wantsOpen = false
    #if targetEnvironment(macCatalyst) || os(macOS)
    private let sourceDraft = AsterSourceDraft()
    #endif

    init(configuration: LocalConfiguration? = nil) {
        self.configuration = configuration
    }

    var hostError: String? { frame?.cleanupError?.message ?? nativeError ?? frame?.error?.message }
    var readerError: String? { frame?.readerError?.message }
    var projects: [LibraryProject] { frame?.projects.entries ?? [] }
    var projectCursor: String? { frame?.projects.nextCursor }
    var project: LibraryProject? { frame?.project }
    var sources: [LibrarySource] { frame?.sources.entries ?? [] }
    var sourceCursor: String? { frame?.sources.nextCursor }
    var selectedSource: LibrarySource? { frame?.selected }
    var document: DocumentReadState? { frame?.document }
    var connection: LibraryConnection? { frame?.connection }
    var selections: [LibrarySelection] { frame?.selections ?? [] }
    var localSources: [LibraryLocalSource] { frame?.local.entries ?? [] }
    var localCursor: String? { frame?.local.nextCursor }
    var loading: Bool { frame?.loading ?? false }
    var canManageSources: Bool { control != nil && isOpen && !transitioning }
    var canManageCurrentProject: Bool { canManageSources && frame?.canManage == true }
    var scope: UInt64 { frame?.scope ?? 0 }

    func setActive(_ active: Bool) {
        wantsOpen = active
        if !active { discovery?.stop(); discovery = nil }
        guard transition == nil else { return }
        transitioning = true
        transition = Task {
            defer { transitioning = false; transition = nil }
            while wantsOpen != isOpen {
                if !wantsOpen {
                    if let failure = await closeRuntime() {
                        nativeError = cleanupMessage(nativeError, adding: failure)
                        wantsOpen = false
                    }
                    continue
                }
                do { try await openRuntime() }
                catch {
                    let opening = Self.describe(error)
                    wantsOpen = false
                    if let cleanup = await closeRuntime() {
                        nativeError = "\(opening) Cleanup: \(cleanup)"
                    } else {
                        nativeError = opening
                        lifecycle = "Connection unavailable"
                    }
                }
            }
        }
    }

    private func openRuntime() async throws {
        nativeError = nil
        discoveryError = nil
        lifecycle = "Opening library"
        let config = try configuration ?? LocalConfiguration.load()
        configuration = config
        #if targetEnvironment(macCatalyst) || os(macOS)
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
        let workspace = try opened.workspace()
        self.workspace = workspace
        if let position { workspace.resume(position: position) }
        let stream = workspace.states()
        self.stream = stream
        observing = Task { [weak self] in
            do {
                for try await state in stream {
                    guard let self, self.isOpen, !Task.isCancelled else { return }
                    self.frame = state
                    if state.requiresReopen {
                        self.nativeError = state.connection.error?.message ?? "The configured connection failed."
                        self.setActive(false)
                        return
                    }
                }
            } catch {
                if !Task.isCancelled { self?.nativeError = Self.describe(error) }
            }
        }
        #if !targetEnvironment(macCatalyst) && !os(macOS)
        do {
            let discoveryGeneration = try await opened.beginDiscovery()
            let bridge = try PeerDiscoveryBridge(generation: discoveryGeneration, sink: { [weak self, weak opened] event in
                guard let self, self.isOpen, let opened, self.library === opened else { return false }
                do { try opened.discoveryEvent(event: Self.discoveryEvent(event)); return true }
                catch { self.discoveryError = "Local discovery paused. Reopen the library to restart it."; return false }
            }, onFailure: { [weak self, weak opened] _ in
                guard let self, let opened, self.library === opened else { return }
                self.discoveryError = "Local discovery is unavailable. Configured routes remain active."
            })
            discovery = bridge
            try bridge.start()
        } catch {
            discovery?.stop()
            discovery = nil
            discoveryError = "Local discovery is unavailable. Configured routes remain active."
        }
        #endif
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

    func refresh() { workspace?.refresh() }
    func nextProjects() { workspace?.nextProjects() }
    func selectProject(_ value: LibraryProject?) { workspace?.selectProject(itemId: value?.itemId) }
    func nextSources() { workspace?.nextSources() }
    func nextLocalSources() { workspace?.nextLocalSources() }
    func selectDocument(_ value: LibrarySource?) { workspace?.selectDocument(itemId: value?.itemId) }
    func reloadReader() { workspace?.reload() }

    /// Capture the original workspace as well as its document scope. A delayed
    /// script message cannot navigate a replacement library or reader.
    var followLink: (String) -> Void {
        { [weak workspace, scope] href in workspace?.follow(scope: scope, href: href) }
    }

    #if targetEnvironment(macCatalyst) || os(macOS)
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
                _ = try await control.publish(draft: sourceDraft, title: root.lastPathComponent, root: root.path,
                    relativePath: directory ? "" : url.lastPathComponent, kind: directory ? .directory : .file)
                nativeError = nil
            } catch { nativeError = Self.describe(error) }
        }
    }
    #endif

    func deselect(_ selection: LibrarySelection) {
        guard sourceCommand == nil, let control, canManageCurrentProject else { return }
        changingSources = true
        sourceCommand = Task {
            defer { changingSources = false; sourceCommand = nil }
            do { try await control.stopPublishing(selectionId: selection.id); nativeError = nil }
            catch { nativeError = Self.describe(error) }
        }
    }

    func reportPickerFailure() { nativeError = "The selected source could not be opened. Choose it again and check access permissions." }

    private func closeRuntime() async -> String? {
        lifecycle = "Closing library"
        isOpen = false
        stream?.cancel()
        observing?.cancel()
        discovery?.stop()
        discovery = nil
        await observing?.value
        await sourceCommand?.value
        if let workspace { position = workspace.position() }
        var failures: [String] = []
        if let message = await conversations.close() { failures.append(message) }
        do { try await stream?.close() } catch { failures.append(Self.describe(error)) }
        do { try await library?.close() } catch { failures.append(Self.describe(error)) }
        stream = nil
        observing = nil
        workspace = nil
        frame = nil
        library = nil
        control = nil
        lifecycle = failures.isEmpty ? "Closed" : "Close failed"
        return failures.isEmpty ? nil : failures.joined(separator: "\n")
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
