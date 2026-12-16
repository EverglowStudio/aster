import AsterFfiApple
import SwiftUI

@MainActor
struct DocumentView: View {
    @ObservedObject var model: DocumentModel
    @State private var showSources = false
    @State private var columnVisibility = NavigationSplitViewVisibility.automatic

    var body: some View {
        NavigationSplitView(columnVisibility: $columnVisibility) {
            List(selection: Binding(
                get: { model.project?.itemId },
                set: { id in
                    if let project = model.projects.first(where: { $0.itemId == id }) {
                        model.selectProject(project)
                    }
                })) {
                Section { ConnectionView(model: model) }
                Section("Projects") {
                    ForEach(model.projects, id: \.itemId) { project in
                        NavigationLink(value: project.itemId) {
                            Label(project.title, systemImage: "folder")
                        }.accessibilityIdentifier("aster.project.\(project.projectId)")
                    }
                    if model.projects.isEmpty && !model.loading {
                        Text("No published projects on this device yet.").foregroundStyle(.secondary)
                    }
                    if model.projectCursor != nil {
                        Button("Next projects") { model.nextProjects() }
                            .disabled(model.loading).accessibilityIdentifier("aster.projects.next")
                    }
                }
            }
            .navigationTitle("Aster")
            #if !targetEnvironment(macCatalyst)
            .toolbar {
                ToolbarItem(id: "aster.library.refresh", placement: .primaryAction) {
                    ToolbarActionButton("Refresh", systemImage: "arrow.clockwise",
                                        isDisabled: !model.isOpen || model.loading,
                                        accessibilityIdentifier: "aster.refresh") { model.refresh() }
                }
            }
            #endif
        } detail: {
            NavigationStack {
                DocumentListView(model: model)
                    .navigationDestination(isPresented: Binding(
                        get: { model.selectedSource != nil },
                        set: { if !$0 { model.selectDocument(nil) } })) {
                        DocumentReaderView(model: model)
                    }
            }
        }
        #if targetEnvironment(macCatalyst)
        .nativeWindowToolbar(model.selectedSource?.title ?? model.project?.title ?? "Aster",
                             isEnabled: !showSources, actions: nativeActions)
        #endif
        .sheet(isPresented: $showSources) { SourceManagementView(model: model) }
    }

    #if targetEnvironment(macCatalyst)
    private var nativeActions: [NativeToolbarAction] {
        var actions = [
            NativeToolbarAction(columnVisibility == .detailOnly ? "Show Sidebar" : "Hide Sidebar",
                                systemImage: "sidebar.left", identifier: "aster.sidebar.toggle", isNavigational: true) {
                columnVisibility = columnVisibility == .detailOnly ? .all : .detailOnly
            },
        ]
        if model.selectedSource != nil {
            actions.append(NativeToolbarAction("Back to documents", systemImage: "chevron.backward",
                                               identifier: "aster.reader.back", isNavigational: true) {
                model.selectDocument(nil)
            })
        }
        actions.append(NativeToolbarAction("Refresh", systemImage: "arrow.clockwise",
            isDisabled: !model.isOpen || model.loading, identifier: "aster.refresh") { model.refresh() })
        actions.append(NativeToolbarAction("Sources", systemImage: "folder.badge.gearshape",
            isDisabled: !model.canManageSources, identifier: "aster.sources.manage") { showSources = true })
        return actions
    }
    #endif
}

@MainActor
private struct DocumentListView: View {
    @ObservedObject var model: DocumentModel

    var body: some View {
        List {
            if let project = model.project {
                Section(project.title) {
                    ForEach(model.sources, id: \.sourceId) { source in
                        Button { model.selectDocument(source) } label: {
                            VStack(alignment: .leading, spacing: 5) {
                                Label(source.title, systemImage: source.markdown ? "doc.richtext" : "doc.text")
                                Text(source.relativePath).font(.caption).foregroundStyle(.secondary)
                                if source.status != .ready {
                                    Text(sourceStatus(source.status, source.problem)).font(.caption).foregroundStyle(.orange)
                                }
                            }.padding(.vertical, 4)
                        }.accessibilityIdentifier("aster.document.\(source.itemId)")
                    }
                    if model.sources.isEmpty && !model.loading {
                        Text("No published documents in this page. More metadata may still be arriving.")
                            .foregroundStyle(.secondary)
                    }
                    if model.sourceCursor != nil {
                        Button("Next documents") { model.nextSources() }
                            .disabled(model.loading).accessibilityIdentifier("aster.documents.next")
                    }
                    Button("First page") { model.refresh() }.disabled(model.loading || !model.isOpen)
                }
            } else {
                Text("Choose a project to read its published documents.").foregroundStyle(.secondary)
            }
            if model.loading { ProgressView("Loading documents") }
            if let error = model.hostError { Text(error).foregroundStyle(.red).accessibilityIdentifier("aster.host-error") }
        }
        .navigationTitle(model.project?.title ?? "Documents")
        .refreshable { model.refresh() }
    }
}

@MainActor
private struct DocumentReaderView: View {
    @ObservedObject var model: DocumentModel
    @Environment(\.colorScheme) private var colorScheme
    @Environment(\.openURL) private var openURL
    @ScaledMetric(relativeTo: .body) private var fontScale = 1.0
    @State private var rendererError: String?

    var body: some View {
        VStack(spacing: 0) {
            HStack {
                Label(accessLabel, systemImage: model.document?.access == .cached ? "internaldrive" : "doc.text")
                    .font(.caption).accessibilityIdentifier("aster.document.access")
                Spacer()
                Text("Read only").font(.caption).foregroundStyle(.secondary)
            }.padding(.horizontal).padding(.vertical, 8)
            if let source = model.selectedSource, source.status != .ready {
                Text(sourceStatus(source.status, source.problem)).font(.caption).foregroundStyle(.orange)
                    .padding(.horizontal).accessibilityIdentifier("aster.document.source-status")
                if model.document?.document.body?.text != nil {
                    Text("Showing the last published content").font(.caption).foregroundStyle(.secondary)
                }
            }
            if let error = rendererError ?? model.readerError ?? model.document?.document.error?.message ?? model.hostError {
                Text(error).font(.caption).foregroundStyle(.red).padding()
                    .accessibilityIdentifier("aster.reader.error")
            }
            if model.isOpen, let state = model.document, let source = model.selectedSource {
                let follow = model.followLink
                DocumentWebView(display: DocumentDisplay(state: state.document, markdown: source.markdown,
                    subtitle: source.relativePath.utf16.count <= 512 ? source.relativePath : nil,
                    theme: colorScheme == .dark ? "dark" : "light",
                    scale: min(2, max(0.85, fontScale))), onLink: { handleLink($0, follow: follow) },
                    onError: { rendererError = $0 })
                    .id(model.scope).accessibilityIdentifier("aster.reader.webview")
            } else if model.isOpen {
                ProgressView("Opening document").frame(maxWidth: .infinity, maxHeight: .infinity)
            } else {
                Text("The library is closed. Reopen it to read the saved document.")
                    .frame(maxWidth: .infinity, maxHeight: .infinity)
            }
        }
        .onChange(of: model.scope) { _ in rendererError = nil }
        .navigationTitle(model.selectedSource?.title ?? "Document")
        .navigationBarTitleDisplayMode(.inline)
        #if targetEnvironment(macCatalyst)
        .preference(key: NativeToolbarActionsKey.self, value: [
            NativeToolbarAction("Reload reader", systemImage: "arrow.clockwise",
                                isDisabled: !model.isOpen, identifier: "aster.reader.reload") {
                rendererError = nil; model.reloadReader()
            },
        ])
        #else
        .toolbar {
            ToolbarItem(id: "aster.reader.reload", placement: .primaryAction) {
                ToolbarActionButton("Reload reader", systemImage: "arrow.clockwise",
                                    isDisabled: !model.isOpen, accessibilityIdentifier: "aster.reader.reload") {
                    rendererError = nil; model.reloadReader()
                }
            }
        }
        #endif
    }

    private var accessLabel: String {
        guard let access = model.document?.access else { return "Loading" }
        switch access {
        case .notLoaded: return "Body not downloaded"
        case .syncing: return "Downloading body"
        case .readable: return "Ready to read"
        case .cached: return "Saved on this device"
        case .unavailable: return "Document unavailable"
        case .error: return "Document error"
        case .closed: return "Library closed"
        }
    }

    private func handleLink(_ href: String, follow: (String) -> Void) {
        if let url = URL(string: href), let scheme = url.scheme?.lowercased() {
            guard ["https", "http", "mailto"].contains(scheme), url.user == nil, url.password == nil else { return }
            openURL(url)
        } else if !href.hasPrefix("//") && !href.hasPrefix("/") {
            follow(href)
        }
    }
}
