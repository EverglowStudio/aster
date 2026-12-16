import AsterFfiApple
import SwiftUI

@MainActor
struct ConversationView: View {
    @ObservedObject var model: ConversationModel
    let projects: [LibraryProject]
    let hasMoreProjects: Bool
    let nextProjects: () -> Void
    private enum Selection: Hashable {
        case project(String)
        case conversation(String)
    }

    private var selection: Binding<Selection?> {
        Binding(get: {
            if let chat = model.selected { return .conversation(chat.itemId) }
            return model.project.map { .project($0.projectId) }
        }, set: { value in
            switch value {
            case let .project(id):
                if let project = projects.first(where: { $0.projectId == id }) { model.useProject(project) }
            case let .conversation(id):
                if let chat = model.conversations.first(where: { $0.itemId == id }) { model.select(chat) }
            case nil: break
            }
        })
    }
    @State private var showControls = false
    @State private var columnVisibility = NavigationSplitViewVisibility.automatic

    var body: some View {
        NavigationSplitView(columnVisibility: $columnVisibility) {
            List(selection: selection) {
                Section("Execution project") {
                    ForEach(projects, id: \.itemId) { project in
                        NavigationLink(value: Selection.project(project.projectId)) {
                            Label(project.title, systemImage: "folder")
                        }.accessibilityIdentifier("aster.chat.project.\(project.projectId)")
                    }
                    if hasMoreProjects { Button("Next projects", action: nextProjects) }
                }
                Section("Conversations") {
                    ForEach(model.conversations, id: \.itemId) { conversation in
                        NavigationLink(value: Selection.conversation(conversation.itemId)) { Text(conversation.title) }
                            .accessibilityIdentifier("aster.chat.conversation.\(conversation.itemId)")
                    }
                    if model.nextConversation != nil {
                        Button("Next conversations") { model.nextConversations() }.disabled(model.loading)
                    }
                    if model.conversations.isEmpty { Text("No conversations in this page.").foregroundStyle(.secondary) }
                }
            }
            .navigationTitle("Conversations")
            #if !targetEnvironment(macCatalyst)
            .toolbar {
                ToolbarItem(placement: .primaryAction) {
                    ToolbarActionButton("Refresh", systemImage: "arrow.clockwise", isDisabled: !model.isOpen || model.loading,
                        accessibilityIdentifier: "aster.chat.refresh") { model.refresh() }
                }
                ToolbarItem(placement: .primaryAction) {
                    ToolbarActionButton("Controls", systemImage: "slider.horizontal.3", isDisabled: !model.isOpen,
                        accessibilityIdentifier: "aster.chat.controls") { showControls = true }
                }
            }
            #endif
        } detail: {
            NavigationStack {
                VStack(spacing: 0) {
                    if !model.isOpen { Text("Open the library from Documents to read conversations.").padding() }
                    if let error = model.error { Text(error).font(.caption).foregroundStyle(.red).padding() }
                    if let error = model.cleanupError { Text("Cleanup: \(error)").font(.caption).foregroundStyle(.red).padding() }
                    if let conversation = model.selected {
                        ConversationDetail(model: model, commands: model.commands, conversation: conversation)
                    } else if let project = model.project {
                        NewConversationForm(commands: model.commands, project: project)
                    } else {
                        Text("Choose a conversation, or choose an execution project to create a task.")
                            .foregroundStyle(.secondary).padding()
                    }
                }.navigationTitle(model.selected?.title ?? "Codex")
            }
        }
        #if targetEnvironment(macCatalyst)
        .nativeWindowToolbar(model.selected?.title ?? "Codex", isEnabled: !showControls, actions: [
            NativeToolbarAction(columnVisibility == .detailOnly ? "Show Sidebar" : "Hide Sidebar",
                                systemImage: "sidebar.left", identifier: "aster.chat.sidebar.toggle", isNavigational: true) {
                columnVisibility = columnVisibility == .detailOnly ? .all : .detailOnly
            },
            NativeToolbarAction("Refresh", systemImage: "arrow.clockwise", isDisabled: !model.isOpen || model.loading,
                                identifier: "aster.chat.refresh") { model.refresh() },
            NativeToolbarAction("Controls", systemImage: "slider.horizontal.3", isDisabled: !model.isOpen,
                                identifier: "aster.chat.controls") { showControls = true },
        ])
        #endif
        .sheet(isPresented: $showControls) {
            ConversationCommandView(commands: model.commands, conversationID: model.selected?.itemId)
        }
    }
}

@MainActor
private struct NewConversationForm: View {
    @ObservedObject var commands: ConversationCommands
    let project: LibraryProject

    var body: some View {
        Form {
            Section("New task in \(project.title)") {
                TextField("Task title", text: $commands.titleDraft).accessibilityIdentifier("aster.chat.title")
                TextField("Model (use owner's default when empty)", text: $commands.modelDraft)
                    .textInputAutocapitalization(.never).autocorrectionDisabled()
                Text("Execution node: \(project.executionNodeId)").font(.caption)
                Button("Create task") { commands.create(project: project) }
                    .disabled(!commands.canPrepare || commands.titleDraft.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty)
                    .accessibilityIdentifier("aster.chat.create")
                if commands.busy { ProgressView("Waiting for command receipt") }
                if let error = commands.error { Text(error).foregroundStyle(.red) }
                if !commands.available { Text("Execution controls are unavailable. Published conversations remain readable.").foregroundStyle(.secondary) }
                Text("After preparation, open the task from Conversations. Inspect its receipt in Controls before sending input.").font(.caption)
            }
        }
    }
}

@MainActor
private struct ConversationDetail: View {
    @ObservedObject var model: ConversationModel
    @ObservedObject var commands: ConversationCommands
    let conversation: ChatConversation
    @Environment(\.colorScheme) private var colorScheme
    @Environment(\.openURL) private var openURL
    @ScaledMetric(relativeTo: .body) private var fontScale = 1.0
    @State private var rendererError: String?
    @State private var rendererID = makeUUIDv7()

    var body: some View {
        VStack(spacing: 0) {
            HStack {
                Button("First turns") { model.firstTurns() }.disabled(model.loading || !model.isOpen)
                if model.nextTurn != nil {
                    Button("Next turns") { model.nextTurns() }.disabled(model.loading)
                        .accessibilityIdentifier("aster.chat.turns.next")
                }
                Button("Latest") { model.latestTurns() }.disabled(model.loading || !model.isOpen)
                    .accessibilityIdentifier("aster.chat.turns.latest")
                Spacer()
                if model.loading { ProgressView() }
                Button("Reload display") { rendererID = makeUUIDv7(); rendererError = nil; model.reloadBodies() }
                    .disabled(!model.isOpen).accessibilityIdentifier("aster.chat.reload")
            }.font(.caption).padding(.horizontal)
            if let error = rendererError { Text(error).font(.caption).foregroundStyle(.red).padding(.horizontal) }
            if let error = commands.error { Text(error).font(.caption).foregroundStyle(.orange).padding(.horizontal) }
            if model.isOpen {
                ConversationWebView(display: ConversationDisplay(conversation: conversation,
                    rows: model.turns, states: model.bodies, theme: colorScheme == .dark ? "dark" : "light",
                    scale: min(2, max(0.85, fontScale))), onLink: openLink, onError: { rendererError = $0 })
                    .id("\(conversation.itemId):\(rendererID)").accessibilityIdentifier("aster.chat.webview")
                ForEach(model.turns, id: \.turn.identity.itemId) { row in
                    if let token = model.frame?.window, let state = model.bodies[row.turn.identity.itemId] {
                        if let error = state.error { Text("\(error.code): \(error.message)").font(.caption).foregroundStyle(.orange) }
                        if case let .page(_, bodyError, entries, next) = state.content {
                            if let bodyError { Text(bodyError).font(.caption).foregroundStyle(.red) }
                            HStack {
                                Text("\(row.turn.role == .user ? "Your" : "Codex") turn · \(row.turn.identity.itemId.prefix(8))").font(.caption)
                                Button("First entry") { model.entryPage(window: token, item: row.turn.identity.itemId, afterEntry: nil) }
                                if next != nil, let anchor = entries.last?.entryId {
                                    Button("Next entry") { model.entryPage(window: token, item: row.turn.identity.itemId, afterEntry: anchor) }
                                }
                            }.font(.caption).disabled(model.loading).padding(.horizontal)
                        }
                    }
                }
            } else { Spacer() }
            ConversationComposer(commands: commands, conversation: conversation)
        }
    }

    private func openLink(_ value: String) {
        guard let url = URL(string: value), let scheme = url.scheme?.lowercased(),
              ["https", "http", "mailto"].contains(scheme), url.user == nil, url.password == nil else {
            rendererError = "Open referenced documents from the Documents library. Relative links do not grant file access."
            return
        }
        openURL(url)
    }
}
