import SwiftUI

@main
@MainActor
struct AsterApp: App {
    private enum Section: Hashable {
        case documents
        case conversations
    }

    @StateObject private var model = DocumentModel()
    @State private var section = Section.documents
    @Environment(\.scenePhase) private var scenePhase

    var body: some Scene {
        WindowGroup {
            TabView(selection: $section) {
                DocumentView(model: model)
                    .tabItem { Label("Documents", systemImage: "doc.text") }
                    .tag(Section.documents)
                ConversationView(model: model.conversations, projects: model.projects,
                    hasMoreProjects: model.projectCursor != nil, nextProjects: model.nextProjects)
                    .tabItem { Label("Conversations", systemImage: "bubble.left.and.bubble.right") }
                    .tag(Section.conversations)
            }
                #if targetEnvironment(macCatalyst)
                .safeAreaInset(edge: .top) {
                    Picker("Section", selection: $section) {
                        Text("Documents").tag(Section.documents)
                            .accessibilityIdentifier("aster.navigation.documents")
                        Text("Conversations").tag(Section.conversations)
                            .accessibilityIdentifier("aster.navigation.conversations")
                    }
                    .pickerStyle(.segmented)
                    .accessibilityIdentifier("aster.navigation.section")
                    .padding(.horizontal)
                    .padding(.vertical, 8)
                    .background(.bar)
                }
                #endif
                .task { model.setActive(scenePhase == .active) }
                .onChange(of: scenePhase) { phase in
                    if phase == .active { model.setActive(true) }
                    if phase == .background { model.setActive(false) }
                }
        }
    }
}
